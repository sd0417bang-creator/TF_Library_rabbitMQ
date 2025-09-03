using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using SFA.Messaging.RabbitMQ.Core.Exceptions;
using SFA.Messaging.RabbitMQ.Core.Interfaces;
using SFA.Messaging.RabbitMQ.Core.Models;
using System.Collections.Concurrent;
using System.Text.Json;

namespace SFA.Messaging.RabbitMQ.Implementations.Rpc;

/// <summary>
/// RabbitMQ를 사용한 RPC(원격 프로시저 호출) 클라이언트 기본 구현체
/// 동기식 요청-응답 패턴을 비동기적으로 처리합니다.
/// </summary>
/// <remarks>
/// 이 클래스는 correlation ID를 사용하여 요청과 응답을 매칭하며,
/// 타임아웃과 취소 토큰을 지원합니다.
/// </remarks>
public class DefaultRpcClient : IRpcClient
{
    #region Fields

    /// <summary>연결 관리자 인스턴스</summary>
    private readonly IConnectionManager _connectionManager;

    /// <summary>로깅을 위한 ILogger 인스턴스</summary>
    private readonly ILogger<DefaultRpcClient> _logger;

    /// <summary>RPC 구성 옵션</summary>
    private readonly RpcOptions _options;

    /// <summary>대기 중인 RPC 요청들을 관리하는 스레드 안전 딕셔너리</summary>
    private readonly ConcurrentDictionary<string, TaskCompletionSource<byte[]>> _pendingRequests;

    /// <summary>응답을 받을 큐의 이름</summary>
    private readonly string _replyQueueName;

    /// <summary>현재 사용 중인 RabbitMQ 연결</summary>
    private IConnection? _connection;

    /// <summary>RPC 호출을 위한 채널</summary>
    //private IModel? _channel; //v6
    private IChannel? _channel; //v7

    /// <summary>응답 메시지를 처리하는 소비자</summary>
    private AsyncEventingBasicConsumer? _consumer;

    /// <summary>객체 해제 상태를 나타내는 플래그</summary>
    private volatile bool _disposed;

    #endregion

    #region Constructor

    /// <summary>
    /// DefaultRpcClient의 새 인스턴스를 초기화합니다.
    /// </summary>
    /// <param name="connectionManager">연결 관리자</param>
    /// <param name="logger">로깅을 위한 ILogger 인스턴스</param>
    /// <param name="options">RPC 구성 옵션</param>
    // /// <exception cref="ArgumentNullException">매개변수 중 하나가 null인 경우</exception>
    public DefaultRpcClient(
        IConnectionManager connectionManager,
        ILogger<DefaultRpcClient> logger,
        RpcOptions options)
    {
        _connectionManager = connectionManager ?? throw new ArgumentNullException(nameof(connectionManager));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _options = options ?? throw new ArgumentNullException(nameof(options));

        _pendingRequests = new ConcurrentDictionary<string, TaskCompletionSource<byte[]>>();
        _replyQueueName = _options.ReplyQueueName ?? "amq.rabbitmq.reply-to";

        _logger.LogDebug("DefaultRpcClient 초기화됨: ReplyQueue={ReplyQueue}", _replyQueueName);
    }

    #endregion

    #region Public Methods

    /// <summary>
    /// 원격 서비스에 비동기 RPC 호출을 수행합니다.
    /// </summary>
    /// <typeparam name="TRequest">요청 메시지의 타입</typeparam>
    /// <typeparam name="TResponse">응답 메시지의 타입</typeparam>
    /// <param name="request">전송할 요청 객체</param>
    /// <param name="routingKey">라우팅 키</param>
    /// <param name="timeout">타임아웃 기간 (기본값: RpcOptions.DefaultTimeout)</param>
    /// <param name="cancellationToken">작업 취소를 위한 토큰</param>
    /// <returns>응답 객체</returns>
    /// <exception cref="ArgumentNullException">request 또는 routingKey가 null인 경우</exception>
    /// <exception cref="ObjectDisposedException">RpcClient가 이미 해제된 경우</exception>
    /// <exception cref="TimeoutException">지정된 시간 내에 응답을 받지 못한 경우</exception>
    /// <exception cref="OperationCanceledException">작업이 취소된 경우</exception>
    /// <exception cref="InvalidOperationException">응답이 null인 경우</exception>
    /// <exception cref="JsonException">요청 직렬화 또는 응답 역직렬화에 실패한 경우</exception>
    /// <remarks>
    /// 이 메서드는 correlation ID를 생성하여 요청과 응답을 매칭합니다.
    /// 타임아웃은 요청 전송부터 응답 수신까지의 전체 시간을 기준으로 합니다.
    /// </remarks>
    public async Task<TResponse> CallAsync<TRequest, TResponse>(
        TRequest request,
        string routingKey,
        TimeSpan timeout = default,
        CancellationToken cancellationToken = default)
    {
        // 매개변수 유효성 검사
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(routingKey);
        ObjectDisposedException.ThrowIf(_disposed, this);

        // 타임아웃 결정
        var actualTimeout = timeout == default ? _options.DefaultTimeout : timeout;

        // 채널 준비
        await EnsureChannelAsync(cancellationToken);

        // 고유한 correlation ID 생성
        var correlationId = Guid.NewGuid().ToString();
        var tcs = new TaskCompletionSource<byte[]>();

        // 대기 중인 요청 목록에 추가
        _pendingRequests[correlationId] = tcs;

        try
        {
            // 메시지 속성 설정

            //v6
            //var properties = _channel!.CreateBasicProperties();
            //properties.ReplyTo = _replyQueueName;
            //properties.CorrelationId = correlationId;
            //properties.Expiration = ((int)actualTimeout.TotalMilliseconds).ToString();// 메시지 TTL

            //v7 추가
            var channel = _channel ?? throw new InvalidOperationException("Channel is not initialized.");

            //v7
            var properties = new BasicProperties
            {
                ReplyTo = _replyQueueName,
                CorrelationId = correlationId,
                Expiration = ((int)actualTimeout.TotalMilliseconds).ToString()
                // 필요 시 ContentType, DeliveryMode 등 추가 설정 가능
            };

            // 요청 메시지 직렬화
            var body = JsonSerializer.SerializeToUtf8Bytes(request, new JsonSerializerOptions
            {
                PropertyNamingPolicy = JsonNamingPolicy.CamelCase
            });

            var exchangeName = _options.RequestExchange ?? "";

            _logger.LogDebug("RPC 요청 전송: CorrelationId={CorrelationId}, RoutingKey={RoutingKey}, Exchange={Exchange}",
                correlationId, routingKey, exchangeName);

            using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            cts.CancelAfter(actualTimeout);

            // RPC 요청 전송
            //_channel.BasicPublish(
            //    exchange: exchangeName,
            //    routingKey: routingKey,
            //    basicProperties: properties,
            //    body: body); v6

            // v7 시그니처 권장 오버로드: (exchange, routingKey, mandatory, basicProperties, ReadOnlyMemory<byte>)
            await channel.BasicPublishAsync(
                 exchange: exchangeName,
                 routingKey: routingKey,
                 mandatory: false,
                 basicProperties: properties,
                 body: body,
                 cancellationToken: cts.Token);

            // 타임아웃과 취소 토큰을 결합한 토큰 소스 생성
            using var cancellationTokenSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            cancellationTokenSource.CancelAfter(actualTimeout);

            // 응답 대기
            var responseBody = await tcs.Task.WaitAsync(cancellationTokenSource.Token);

            // 응답 역직렬화
            var response = JsonSerializer.Deserialize<TResponse>(responseBody, new JsonSerializerOptions
            {
                PropertyNamingPolicy = JsonNamingPolicy.CamelCase
            });

            _logger.LogDebug("RPC 응답 수신 완료: CorrelationId={CorrelationId}", correlationId);

            return response ?? throw new InvalidOperationException("RPC 응답이 null입니다");
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            _logger.LogDebug("RPC 호출 취소됨: CorrelationId={CorrelationId}", correlationId);
            throw;
        }
        catch (OperationCanceledException)
        {
            _logger.LogWarning("RPC 호출 타임아웃: CorrelationId={CorrelationId}, Timeout={Timeout}",
                correlationId, actualTimeout);
            throw new TimeoutException($"RPC 호출 타임아웃: {actualTimeout}");
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "RPC 호출 실패: CorrelationId={CorrelationId}, RoutingKey={RoutingKey}",
                correlationId, routingKey);
            throw;
        }
        finally
        {
            // 대기 중인 요청 목록에서 제거
            _pendingRequests.TryRemove(correlationId, out _);
        }
    }

    #endregion

    #region Private Methods

    /// <summary>
    /// RabbitMQ 채널이 준비되었는지 확인하고, 필요시 새로 생성합니다.
    /// </summary>
    /// <param name="cancellationToken">작업 취소를 위한 토큰</param>
    /// <returns>채널 준비 완료를 나타내는 Task</returns>
    /// <exception cref="ConnectionException">연결 또는 채널 생성에 실패한 경우</exception>
    /// <remarks>
    /// Reply queue consumer 설정도 이 메서드에서 수행됩니다.
    /// </remarks>
    private async Task EnsureChannelAsync(CancellationToken cancellationToken)
    {
        // 기존 채널이 활성 상태인 경우 재사용
        if (_channel?.IsOpen == true)
        {
            _logger.LogDebug("기존 채널 재사용");
            return;
        }

        _logger.LogDebug("새 채널 생성 시작");

        // 기존 리소스 정리
        //_connection?.Dispose(); //연결은 Fool에서 재사용
        _channel?.Dispose();

        // 새 연결 및 채널 생성
        _connection = await _connectionManager.GetConnectionAsync(cancellationToken);
        //_channel = _connection.CreateModel(); //v6
        _channel = await _connection.CreateChannelAsync(cancellationToken: cancellationToken); //v7

        // _channel을 non-null 로컬로 고정
        var channel = _channel ?? throw new ConnectionException("Failed to create channel.");

        // Reply queue consumer 설정 (한 번만 설정)
        if (_consumer == null)
        {
            _consumer = new AsyncEventingBasicConsumer(_channel);
            //_consumer.Received += OnReplyReceived; //v6
            _consumer.ReceivedAsync += OnReplyReceived; //v7

            // Reply queue에서 메시지 소비 시작
            //_channel.BasicConsume(
            //    queue: _replyQueueName,
            //    autoAck: true,
            //    consumer: _consumer);  //v6

            await _channel.BasicConsumeAsync(
                queue: _replyQueueName,
                autoAck: true,
                consumer: _consumer,
                cancellationToken: cancellationToken); //v7

            _logger.LogDebug("RPC Reply consumer 시작됨: ReplyQueue={ReplyQueue}", _replyQueueName);
        }

        _logger.LogDebug("채널 준비 완료");
    }

    /// <summary>
    /// Reply queue에서 응답 메시지가 수신될 때 호출되는 이벤트 핸들러입니다.
    /// </summary>
    /// <param name="sender">이벤트 발생자</param>
    /// <param name="args">수신된 메시지 데이터</param>
    /// <returns>처리 완료를 나타내는 Task</returns>
    /// <remarks>
    /// correlation ID를 사용하여 대기 중인 요청을 찾고 결과를 설정합니다.
    /// </remarks>
    //private async Task OnReplyReceived(object sender, BasicDeliverEventArgs args) //v6
    private Task OnReplyReceived(object? sender, BasicDeliverEventArgs args) //v7
    {
        var props = args.BasicProperties;
        if (props is null)
        {
            _logger.LogWarning("응답 메시지에 BasicProperties가 없음");
            return Task.CompletedTask;
        }

        var correlationId = args.BasicProperties.CorrelationId;

        // correlation ID가 없는 메시지 무시
        if (string.IsNullOrEmpty(correlationId))
        {
            _logger.LogWarning("응답 메시지에 correlation ID가 없음");
            return Task.CompletedTask;
        }

        // 대기 중인 요청 찾기 및 결과 설정
        if (_pendingRequests.TryRemove(correlationId, out var tcs))
        {
            try
            {
                tcs.SetResult(args.Body.ToArray());
                _logger.LogDebug("RPC 응답 매칭됨: CorrelationId={CorrelationId}", correlationId);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "응답 처리 중 오류: CorrelationId={CorrelationId}", correlationId);
                tcs.SetException(ex);
            }
        }
        else
        {
            _logger.LogWarning("매칭되지 않는 RPC 응답: CorrelationId={CorrelationId}", correlationId);
        }

        return Task.CompletedTask;
    }

    #endregion

    #region IDisposable Implementation

    /// <summary>
    /// RpcClient가 사용하는 모든 리소스를 해제합니다.
    /// </summary>
    /// <remarks>
    /// 모든 대기 중인 요청을 취소하고 채널을 닫고 연결을 연결 관리자에 반환합니다.
    /// 이 메서드는 스레드 안전하며 여러 번 호출되어도 안전합니다.
    /// </remarks>
    public void Dispose()
    {
        if (_disposed) return;

        _disposed = true;

        // 모든 대기 중인 요청 취소
        foreach (var tcs in _pendingRequests.Values)
        {
            try
            {
                tcs.TrySetCanceled();
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "대기 중인 요청 취소 중 오류 발생");
            }
        }

        _pendingRequests.Clear();

        // 리소스 정리
        _consumer = null;
        _channel?.Dispose();

        // 연결을 풀로 반환
        if (_connection != null)
        {
            _connectionManager.ReturnConnection(_connection);
        }

        _logger.LogDebug("DefaultRpcClient 해제 완료");
    }

    #endregion
}