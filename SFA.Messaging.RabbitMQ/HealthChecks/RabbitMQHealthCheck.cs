using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using SFA.Messaging.RabbitMQ.Core.Interfaces;

namespace SFA.Messaging.RabbitMQ.HealthChecks;

/// <summary>
/// RabbitMQ 연결 상태를 확인하는 헬스체크 구현체
/// ASP.NET Core Health Check 시스템과 통합됩니다.
/// </summary>
/// <remarks>
/// 이 헬스체크는 실제 연결을 생성하고 간단한 큐 작업을 수행하여
/// RabbitMQ 서버의 가용성을 확인합니다.
/// RabbitMQ .NET Client 7.x 호환 버전입니다.
/// </remarks>
public class RabbitMQHealthCheck : IHealthCheck
{
    #region Fields

    /// <summary>연결 관리자 인스턴스</summary>
    private readonly IConnectionManager _connectionManager;

    /// <summary>로깅을 위한 ILogger 인스턴스</summary>
    private readonly ILogger<RabbitMQHealthCheck> _logger;

    #endregion

    #region Constructor

    /// <summary>
    /// RabbitMQHealthCheck의 새 인스턴스를 초기화합니다.
    /// </summary>
    /// <param name="connectionManager">연결 관리자</param>
    /// <param name="logger">로깅을 위한 ILogger 인스턴스</param>
    /// <exception cref="ArgumentNullException">connectionManager 또는 logger가 null인 경우</exception>
    public RabbitMQHealthCheck(
        IConnectionManager connectionManager,
        ILogger<RabbitMQHealthCheck> logger)
    {
        _connectionManager = connectionManager ?? throw new ArgumentNullException(nameof(connectionManager));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    #endregion

    #region Public Methods

    /// <summary>
    /// RabbitMQ 연결 상태를 비동기적으로 확인합니다.
    /// </summary>
    /// <param name="context">헬스체크 컨텍스트</param>
    /// <param name="cancellationToken">작업 취소를 위한 토큰</param>
    /// <returns>헬스체크 결과</returns>
    /// <remarks>
    /// 다음 단계를 통해 헬스체크를 수행합니다:
    /// 1. 연결 생성 및 확인
    /// 2. 채널 생성
    /// 3. 임시 큐 생성 및 삭제
    /// 4. 결과 반환
    /// RabbitMQ 7.x에서 모든 작업이 비동기로 처리됩니다.
    /// </remarks>
    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        var startTime = DateTime.UtcNow;

        try
        {
            _logger.LogDebug("RabbitMQ 헬스체크 시작");

            // 1. 연결 획득 및 상태 확인
            using var connection = await _connectionManager.GetConnectionAsync(cancellationToken);

            if (!connection.IsOpen)
            {
                var errorMessage = "RabbitMQ 연결이 열려있지 않음";
                _logger.LogWarning(errorMessage);
                return HealthCheckResult.Unhealthy(errorMessage);
            }

            // 2. 채널 생성 및 기본 작업 테스트 (RabbitMQ 7.x에서 CreateModel → CreateChannelAsync)
            await using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken);

            if (!channel.IsOpen)
            {
                var errorMessage = "RabbitMQ 채널 생성 실패";
                _logger.LogWarning(errorMessage);
                return HealthCheckResult.Unhealthy(errorMessage);
            }

            // 3. 간단한 큐 작업으로 기능 테스트
            var testQueueName = $"healthcheck-{Guid.NewGuid():N}";

            try
            {
                // 임시 큐 생성 (RabbitMQ 7.x에서 비동기)
                await channel.QueueDeclareAsync(
                    queue: testQueueName,
                    durable: false,
                    exclusive: true,
                    autoDelete: true,
                    arguments: null,
                    noWait: false,
                    cancellationToken: cancellationToken);

                // 큐 정보 확인 (메시지 수 등) - RabbitMQ 7.x에서 비동기
                var queueInfo = await channel.QueueDeclarePassiveAsync(testQueueName, cancellationToken);

                // 임시 큐 삭제 (RabbitMQ 7.x에서 비동기)
                await channel.QueueDeleteAsync(
                    queue: testQueueName,
                    ifUnused: false,
                    ifEmpty: false,
                    noWait: false,
                    cancellationToken: cancellationToken);

                _logger.LogDebug("헬스체크 큐 작업 완료: Queue={Queue}, Messages={Messages}",
                    testQueueName, queueInfo.MessageCount);
            }
            catch (Exception queueEx)
            {
                var errorMessage = $"RabbitMQ 큐 작업 실패: {queueEx.Message}";
                _logger.LogError(queueEx, errorMessage);
                return HealthCheckResult.Unhealthy(errorMessage, queueEx);
            }

            var duration = DateTime.UtcNow - startTime;
            var healthData = new Dictionary<string, object>
            {
                ["connection_open"] = connection.IsOpen,
                ["channel_open"] = channel.IsOpen,
                ["check_duration_ms"] = duration.TotalMilliseconds,
                ["server_properties"] = GetConnectionInfo(connection)
            };

            _logger.LogDebug("RabbitMQ 헬스체크 성공: Duration={Duration}ms", duration.TotalMilliseconds);

            return HealthCheckResult.Healthy("RabbitMQ가 정상적으로 작동중", healthData);
        }
        catch (OperationCanceledException)
        {
            var errorMessage = "RabbitMQ 헬스체크 타임아웃";
            _logger.LogWarning(errorMessage);
            return HealthCheckResult.Unhealthy(errorMessage);
        }
        catch (Exception ex)
        {
            var duration = DateTime.UtcNow - startTime;
            var errorMessage = $"RabbitMQ 헬스체크 실패: {ex.Message}";

            _logger.LogError(ex, "RabbitMQ 헬스체크 실패: Duration={Duration}ms", duration.TotalMilliseconds);

            var healthData = new Dictionary<string, object>
            {
                ["check_duration_ms"] = duration.TotalMilliseconds,
                ["error_type"] = ex.GetType().Name
            };

            return HealthCheckResult.Unhealthy(errorMessage, ex, healthData);
        }
    }

    #endregion

    #region Private Methods

    /// <summary>
    /// RabbitMQ 연결 정보를 추출합니다.
    /// </summary>
    /// <param name="connection">RabbitMQ 연결</param>
    /// <returns>연결 정보 딕셔너리</returns>
    /// <remarks>
    /// 헬스체크 결과에 포함할 서버 정보를 수집합니다.
    /// RabbitMQ 7.x에서 null 허용성 문제를 해결했습니다.
    /// </remarks>
    private static Dictionary<string, object?> GetConnectionInfo(IConnection connection)
    {
        try
        {
            var serverProps = connection.ServerProperties;
            return new Dictionary<string, object?>
            {
                ["server_product"] = GetServerProperty(serverProps, "product"),
                ["server_version"] = GetServerProperty(serverProps, "version"),
                ["client_provided_name"] = connection.ClientProvidedName
            };
        }
        catch (Exception ex)
        {
            return new Dictionary<string, object?>
            {
                ["connection_info_error"] = ex.Message
            };
        }
    }

    /// <summary>
    /// 서버 속성에서 안전하게 문자열 값을 추출합니다.
    /// </summary>
    /// <param name="serverProperties">서버 속성 딕셔너리</param>
    /// <param name="key">추출할 키</param>
    /// <returns>문자열 값 또는 null</returns>
    /// <remarks>
    /// null 허용성 문제를 해결하고 byte[] 변환을 안전하게 처리합니다.
    /// RabbitMQ 7.x에서 ServerProperties는 IDictionary&lt;string, object?&gt; 타입입니다.
    /// </remarks>
    private static string? GetServerProperty(IDictionary<string, object?>? serverProperties, string key)
    {
        if (serverProperties == null)
            return null;

        if (!serverProperties.TryGetValue(key, out var value))
            return null;

        if (value is byte[] bytes && bytes.Length > 0)
        {
            try
            {
                return System.Text.Encoding.UTF8.GetString(bytes);
            }
            catch
            {
                return null;
            }
        }

        return value?.ToString();
    }

    #endregion
}