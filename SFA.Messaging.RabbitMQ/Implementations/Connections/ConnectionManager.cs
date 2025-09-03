using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using SFA.Messaging.RabbitMQ.Configuration;
using SFA.Messaging.RabbitMQ.Core.Interfaces;
using SFA.Messaging.RabbitMQ.Core.Exceptions;

namespace SFA.Messaging.RabbitMQ.Implementations.Connections;

/// <summary>
/// RabbitMQ 연결을 효율적으로 관리하는 연결 관리자 구현체
/// 연결 풀링, 자동 복구, 헬스체크 기능을 제공합니다.
/// </summary>
/// <remarks>
/// 이 클래스는 스레드 안전하며, 연결 재사용을 통해 성능을 최적화합니다.
/// 연결 풀의 크기는 MessagingOptions.MaxConnections로 제한됩니다.
/// </remarks>
public class ConnectionManager : IConnectionManager
{
    #region Fields

    /// <summary>로깅을 위한 ILogger 인스턴스</summary>
    private readonly ILogger<ConnectionManager> _logger;

    /// <summary>메시징 구성 옵션</summary>
    private readonly MessagingOptions _options;

    /// <summary>사용 가능한 연결들을 저장하는 스레드 안전 큐</summary>
    private readonly ConcurrentQueue<IConnection> _availableConnections;

    /// <summary>현재 활성 연결들을 스레드 ID별로 관리하는 딕셔너리</summary>
    private readonly ConcurrentDictionary<int, IConnection> _activeConnections;

    /// <summary>동시 연결 수를 제한하는 세마포어</summary>
    private readonly SemaphoreSlim _connectionSemaphore;

    /// <summary>RabbitMQ 연결을 생성하기 위한 팩토리</summary>
    private readonly ConnectionFactory _factory;

    /// <summary>연결 상태를 주기적으로 체크하는 타이머</summary>
    private readonly Timer _healthCheckTimer;

    /// <summary>객체 해제 상태를 나타내는 플래그</summary>
    private volatile bool _disposed;

    #endregion

    #region Constructor

    /// <summary>
    /// ConnectionManager의 새 인스턴스를 초기화합니다.
    /// </summary>
    /// <param name="options">메시징 구성 옵션</param>
    /// <param name="logger">로깅을 위한 ILogger 인스턴스</param>
    /// <exception cref="ArgumentNullException">options 또는 logger가 null인 경우</exception>
    /// <remarks>
    /// 생성자에서는 연결 팩토리 초기화, 연결 풀 설정, 헬스체크 타이머 시작을 수행합니다.
    /// </remarks>
    public ConnectionManager(IOptions<MessagingOptions> options, ILogger<ConnectionManager> logger)
    {
        // 매개변수 유효성 검사
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));

        // 연결 관리를 위한 컬렉션 초기화
        _availableConnections = new ConcurrentQueue<IConnection>();
        _activeConnections = new ConcurrentDictionary<int, IConnection>();

        // 동시 연결 수 제한을 위한 세마포어 초기화
        _connectionSemaphore = new SemaphoreSlim(_options.MaxConnections, _options.MaxConnections);

        // RabbitMQ 연결 팩토리 생성
        _factory = CreateConnectionFactory();

        // 1분마다 헬스체크를 수행하는 타이머 시작
        _healthCheckTimer = new Timer(PerformHealthCheck, null,
            TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(1));

        _logger.LogInformation("ConnectionManager 초기화됨. MaxConnections: {MaxConnections}", _options.MaxConnections);
    }

    #endregion

    #region Public Methods

    /// <summary>
    /// 사용 가능한 RabbitMQ 연결을 비동기적으로 가져옵니다.
    /// </summary>
    /// <param name="cancellationToken">작업 취소를 위한 토큰</param>
    /// <returns>사용 가능한 IConnection 인스턴스</returns>
    /// <exception cref="ObjectDisposedException">ConnectionManager가 이미 해제된 경우</exception>
    /// <exception cref="ConnectionException">연결 생성에 실패한 경우</exception>
    /// <exception cref="OperationCanceledException">작업이 취소된 경우</exception>
    /// <remarks>
    /// 이 메서드는 먼저 기존 연결 재사용을 시도하고, 
    /// 사용 가능한 연결이 없으면 새 연결을 생성합니다.
    /// </remarks>
    public async Task<IConnection> GetConnectionAsync(CancellationToken cancellationToken = default)
    {
        // 객체 해제 상태 확인
        ObjectDisposedException.ThrowIf(_disposed, this);

        // 동시 연결 수 제한을 위해 세마포어 대기
        await _connectionSemaphore.WaitAsync(cancellationToken);

        try
        {
            // 기존 연결 재사용 시도
            while (_availableConnections.TryDequeue(out var existingConnection))
            {
                // 연결이 여전히 활성 상태인지 확인
                if (existingConnection.IsOpen)
                {
                    // 현재 스레드에 연결 할당
                    _activeConnections[Environment.CurrentManagedThreadId] = existingConnection;
                    _logger.LogDebug("기존 연결 재사용됨 (ThreadId: {ThreadId})", Environment.CurrentManagedThreadId);
                    return existingConnection;
                }

                // 비활성 연결 정리
                existingConnection.Dispose();
                _logger.LogDebug("비활성 연결 정리됨");
            }

            // 새 연결 생성
            return await CreateConnectionWithRetryAsync(cancellationToken);
        }
        finally
        {
            // 세마포어 해제
            _connectionSemaphore.Release();
        }
    }

    /// <summary>
    /// 사용이 완료된 연결을 연결 풀로 반환합니다.
    /// </summary>
    /// <param name="connection">반환할 연결</param>
    /// <remarks>
    /// 연결이 null이거나 비활성 상태이면 해제하고,
    /// 활성 상태이면 재사용을 위해 큐에 추가합니다.
    /// </remarks>
    public void ReturnConnection(IConnection connection)
    {
        // null 체크 및 상태 확인
        if (connection == null || _disposed || !connection.IsOpen)
        {
            connection?.Dispose();
            _logger.LogDebug("연결이 해제됨 (null이거나 비활성 상태)");
            return;
        }

        // 활성 연결 목록에서 제거
        _activeConnections.TryRemove(Environment.CurrentManagedThreadId, out _);

        // 재사용을 위해 사용 가능한 연결 큐에 추가
        _availableConnections.Enqueue(connection);
        _logger.LogDebug("연결이 풀로 반환됨 (ThreadId: {ThreadId})", Environment.CurrentManagedThreadId);
    }

    #endregion

    #region Private Methods

    /// <summary>
    /// RabbitMQ 연결을 위한 ConnectionFactory를 생성합니다.
    /// </summary>
    /// <returns>구성된 ConnectionFactory 인스턴스</returns>
    /// <remarks>
    /// 자동 복구, 네트워크 복구 간격, 하트비트 등을 설정합니다.
    /// </remarks>
    private ConnectionFactory CreateConnectionFactory()
    {
        return new ConnectionFactory
        {
            // 연결 문자열에서 URI 설정
            Uri = new Uri(_options.ConnectionString),

            // 자동 복구 기능 활성화
            AutomaticRecoveryEnabled = _options.Connection.AutomaticRecoveryEnabled,

            // 네트워크 복구 간격 설정
            NetworkRecoveryInterval = _options.Connection.NetworkRecoveryInterval,

            // 하트비트 간격 설정
            RequestedHeartbeat = _options.Connection.HeartbeatInterval,

            // 비동기 소비자 지원 활성화
            //DispatchConsumersAsync = true,

            // 클라이언트 이름 설정 (기본값: 머신명-프로세스ID)
            ClientProvidedName = _options.Connection.ClientProvidedName
                ?? $"{Environment.MachineName}-{Environment.ProcessId}"
        };
    }

    /// <summary>
    /// 재시도 정책을 사용하여 RabbitMQ 연결을 생성합니다.
    /// </summary>
    /// <param name="cancellationToken">작업 취소를 위한 토큰</param>
    /// <returns>성공적으로 생성된 IConnection 인스턴스</returns>
    /// <exception cref="ConnectionException">모든 재시도가 실패한 경우</exception>
    /// <remarks>
    /// 지수 백오프 알고리즘을 사용하여 연결 생성을 재시도합니다.
    /// </remarks>
    private async Task<IConnection> CreateConnectionWithRetryAsync(CancellationToken cancellationToken)
    {
        var delay = _options.RetryPolicy.InitialDelay;
        var maxAttempts = _options.RetryPolicy.MaxAttempts;

        // 최대 재시도 횟수만큼 연결 생성 시도
        for (int attempt = 1; attempt <= maxAttempts; attempt++)
        {
            try
            {
                _logger.LogDebug("연결 생성 시도 {Attempt}/{MaxAttempts}", attempt, maxAttempts);

                // 연결 생성
                var connection = await _factory.CreateConnectionAsync();

                // 연결 이벤트 핸들러 설정
                SetupConnectionEventHandlers(connection);

                // 활성 연결 목록에 추가
                _activeConnections[Environment.CurrentManagedThreadId] = connection;

                _logger.LogInformation("RabbitMQ 연결 생성 성공 (ThreadId: {ThreadId})", Environment.CurrentManagedThreadId);
                return connection;
            }
            catch (Exception ex) when (attempt < maxAttempts)
            {
                _logger.LogWarning(ex, "연결 생성 실패 ({Attempt}/{MaxAttempts}). {Delay}ms 후 재시도",
                    attempt, maxAttempts, delay.TotalMilliseconds);

                // 지정된 시간만큼 대기
                await Task.Delay(delay, cancellationToken);

                // 지수 백오프로 지연 시간 증가
                delay = TimeSpan.FromMilliseconds(Math.Min(
                    delay.TotalMilliseconds * _options.RetryPolicy.BackoffMultiplier,
                    _options.RetryPolicy.MaxDelay.TotalMilliseconds));
            }
        }

        // 모든 재시도 실패 시 예외 발생
        throw new ConnectionException($"최대 재시도 횟수({maxAttempts}) 초과");
    }

    /// <summary>
    /// 연결에 대한 이벤트 핸들러를 설정합니다.
    /// </summary>
    /// <param name="connection">이벤트 핸들러를 설정할 연결</param>
    /// <remarks>
    /// 연결 종료, 복구 오류, 복구 완료 이벤트에 대한 로깅을 설정합니다.
    /// </remarks>
    private void SetupConnectionEventHandlers(IConnection connection)
    {
        // 연결 종료 이벤트 핸들러
        connection.ConnectionShutdownAsync += (sender, args) =>
        {
            _logger.LogWarning("연결 종료됨: {Reason} (Code: {Code})", args.ReplyText, args.ReplyCode);
            return Task.CompletedTask;
        };

        // 연결 복구 오류 이벤트 핸들러 (v6.x+ 에서는 CallbackException 사용)
        connection.CallbackExceptionAsync += (sender, args) =>
        {
            _logger.LogError(args.Exception, "연결 콜백 오류 발생");
            return Task.CompletedTask;
        };

        // 연결 복구 완료 이벤트 핸들러
        connection.RecoverySucceededAsync += (sender, args) =>
        {
            _logger.LogInformation("연결 복구 완료");
            return Task.CompletedTask;
        };

        // (권장) 복구 실패 이벤트도 구독
        connection.ConnectionRecoveryErrorAsync += (sender, args) =>
        {
            _logger.LogError(args.Exception, "연결 복구 오류 발생");
            return Task.CompletedTask;
        };
    }

    /// <summary>
    /// 주기적으로 연결 상태를 체크하고 비정상 연결을 정리합니다.
    /// </summary>
    /// <param name="state">타이머 콜백 상태 (사용하지 않음)</param>
    /// <remarks>
    /// 이 메서드는 타이머에 의해 1분마다 호출되어 연결 풀의 건강성을 유지합니다.
    /// </remarks>
    private void PerformHealthCheck(object? state)
    {
        try
        {
            var cleanedCount = 0;
            var unhealthyConnections = new List<IConnection>();

            // 활성 연결 중 비정상 연결 식별
            foreach (var kvp in _activeConnections)
            {
                if (!kvp.Value.IsOpen)
                {
                    unhealthyConnections.Add(kvp.Value);
                    _activeConnections.TryRemove(kvp.Key, out _);
                }
            }

            // 비정상 연결 정리
            foreach (var connection in unhealthyConnections)
            {
                connection.Dispose();
                cleanedCount++;
            }

            if (cleanedCount > 0)
            {
                _logger.LogInformation("헬스체크에서 {Count}개 비정상 연결 정리됨", cleanedCount);
            }
            else
            {
                _logger.LogDebug("헬스체크 완료: 모든 연결이 정상 상태");
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "헬스체크 수행 중 오류 발생");
        }
    }

    #endregion

    #region IDisposable Implementation

    /// <summary>
    /// ConnectionManager가 사용하는 모든 리소스를 해제합니다.
    /// </summary>
    /// <remarks>
    /// 이 메서드는 스레드 안전하며 여러 번 호출되어도 안전합니다.
    /// </remarks>
    public void Dispose()
    {
        if (_disposed) return;

        _disposed = true;

        // 헬스체크 타이머 중지 및 해제
        _healthCheckTimer?.Dispose();

        // 세마포어 해제
        _connectionSemaphore?.Dispose();

        // 사용 가능한 연결들 모두 해제
        while (_availableConnections.TryDequeue(out var connection))
        {
            connection?.Dispose();
        }

        // 활성 연결들 모두 해제
        foreach (var connection in _activeConnections.Values)
        {
            connection?.Dispose();
        }

        _activeConnections.Clear();

        _logger.LogInformation("ConnectionManager 해제 완료");
    }

    #endregion
}