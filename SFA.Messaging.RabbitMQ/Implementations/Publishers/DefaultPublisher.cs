using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using SFA.Messaging.RabbitMQ.Core.Exceptions;
using SFA.Messaging.RabbitMQ.Core.Interfaces;
using SFA.Messaging.RabbitMQ.Core.Models;
using System.Text.Json;

namespace SFA.Messaging.RabbitMQ.Implementations.Publishers;

/// <summary>
/// RabbitMQ 메시지 발행을 위한 기본 구현체
/// 단일 메시지 발행, 배치 발행, 발행 확인 기능을 제공합니다.
/// </summary>
/// <remarks>
/// 이 클래스는 JSON 직렬화를 사용하여 메시지를 발행하며,
/// 발행 확인 모드를 지원하여 메시지 전달을 보장할 수 있습니다.
/// RabbitMQ .NET Client 7.x 호환 버전입니다.
/// </remarks>
public class DefaultPublisher : IPublisher
{
    #region Fields

    /// <summary>연결 관리자 인스턴스</summary>
    private readonly IConnectionManager _connectionManager;

    /// <summary>로깅을 위한 ILogger 인스턴스</summary>
    private readonly ILogger<DefaultPublisher> _logger;

    /// <summary>발행자 구성 옵션</summary>
    private readonly PublisherOptions _options;

    /// <summary>현재 사용 중인 RabbitMQ 연결</summary>
    private IConnection? _connection;

    /// <summary>메시지 발행을 위한 채널 (RabbitMQ 7.x에서 IModel → IChannel로 변경)</summary>
    private IChannel? _channel;

    /// <summary>객체 해제 상태를 나타내는 플래그</summary>
    private volatile bool _disposed;

    #endregion

    #region Events

    /// <summary>
    /// 메시지 발행 확인 결과를 알리는 이벤트
    /// </summary>
    /// <remarks>
    /// PublishConfirmEventArgs에는 라우팅 키, 성공 여부, 오류 정보가 포함됩니다.
    /// </remarks>
    public event EventHandler<PublishConfirmEventArgs>? PublishConfirmed;

    #endregion

    #region Constructor

    /// <summary>
    /// DefaultPublisher의 새 인스턴스를 초기화합니다.
    /// </summary>
    /// <param name="connectionManager">연결 관리자</param>
    /// <param name="logger">로깅을 위한 ILogger 인스턴스</param>
    /// <param name="options">발행자 구성 옵션</param>
    /// <exception cref="ArgumentNullException">매개변수 중 하나가 null인 경우</exception>
    public DefaultPublisher(
        IConnectionManager connectionManager,
        ILogger<DefaultPublisher> logger,
        PublisherOptions options)
    {
        _connectionManager = connectionManager ?? throw new ArgumentNullException(nameof(connectionManager));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _options = options ?? throw new ArgumentNullException(nameof(options));

        _logger.LogDebug("DefaultPublisher 초기화됨");
    }

    #endregion

    #region Public Methods

    /// <summary>
    /// 단일 메시지를 비동기적으로 발행합니다.
    /// </summary>
    /// <typeparam name="T">발행할 메시지의 타입</typeparam>
    /// <param name="message">발행할 메시지 객체</param>
    /// <param name="context">발행 컨텍스트 (exchange, routing key 등)</param>
    /// <param name="cancellationToken">작업 취소를 위한 토큰</param>
    /// <returns>발행 완료를 나타내는 Task</returns>
    /// <exception cref="ArgumentNullException">message 또는 context가 null인 경우</exception>
    /// <exception cref="ObjectDisposedException">Publisher가 이미 해제된 경우</exception>
    /// <exception cref="PublishException">메시지 발행 중 오류가 발생한 경우</exception>
    /// <remarks>
    /// 메시지는 JSON으로 직렬화되어 발행됩니다.
    /// WaitForConfirm이 true인 경우 BasicPublishAsync await를 통해 발행 확인을 처리합니다.
    /// </remarks>
    public async Task PublishAsync<T>(T message, PublishContext context, CancellationToken cancellationToken = default)
    {
        // 매개변수 유효성 검사
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(context);
        ObjectDisposedException.ThrowIf(_disposed, this);

        // 채널 준비
        await EnsureChannelAsync(cancellationToken);

        try
        {
            // 메시지 직렬화
            var body = SerializeMessage(message);

            // 메시지 속성 생성
            var properties = CreateBasicProperties(context.Properties);

            // Exchange 이름 결정 (컨텍스트 우선, 없으면 기본값 사용)
            var exchangeName = context.ExchangeName ?? _options.DefaultExchange ?? "";

            _logger.LogDebug("메시지 발행 시작: Exchange={Exchange}, RoutingKey={RoutingKey}, MessageType={MessageType}",
                exchangeName, context.RoutingKey, typeof(T).Name);

            // 발행 확인이 요청된 경우 timeout 설정
            CancellationToken publishCancellationToken = cancellationToken;
            if (context.WaitForConfirm && _options.ConfirmSelect && context.Timeout.HasValue)
            {
                var timeoutCts = new CancellationTokenSource(context.Timeout.Value);
                var combinedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);
                publishCancellationToken = combinedCts.Token;
            }

            // 메시지 발행 (RabbitMQ 7.x에서 비동기로 변경, confirmation 활성화 시 await가 confirmation을 기다림)
            await _channel!.BasicPublishAsync(
                exchange: exchangeName,
                routingKey: context.RoutingKey,
                basicProperties: properties,
                body: body,
                mandatory: false,
                cancellationToken: publishCancellationToken);

            // 발행 성공 이벤트 발생
            PublishConfirmed?.Invoke(this, new PublishConfirmEventArgs(context.RoutingKey, true));

            _logger.LogDebug("메시지 발행 성공: RoutingKey={RoutingKey}", context.RoutingKey);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "메시지 발행 실패: RoutingKey={RoutingKey}, MessageType={MessageType}",
                context.RoutingKey, typeof(T).Name);

            // 발행 실패 이벤트 발생
            PublishConfirmed?.Invoke(this, new PublishConfirmEventArgs(context.RoutingKey, false, ex));

            throw new PublishException("메시지 발행 실패", ex);
        }
    }

    /// <summary>
    /// 여러 메시지를 배치로 비동기적으로 발행합니다.
    /// </summary>
    /// <typeparam name="T">발행할 메시지들의 타입</typeparam>
    /// <param name="messages">발행할 메시지들의 컬렉션</param>
    /// <param name="context">발행 컨텍스트</param>
    /// <param name="cancellationToken">작업 취소를 위한 토큰</param>
    /// <returns>배치 발행 완료를 나타내는 Task</returns>
    /// <exception cref="ArgumentNullException">messages 또는 context가 null인 경우</exception>
    /// <exception cref="ObjectDisposedException">Publisher가 이미 해제된 경우</exception>
    /// <exception cref="PublishException">배치 발행 중 오류가 발생한 경우</exception>
    /// <remarks>
    /// 모든 메시지가 동일한 exchange와 routing key로 발행됩니다.
    /// 일부 메시지만 발행되고 오류가 발생한 경우, 발행된 메시지 수가 예외 메시지에 포함됩니다.
    /// </remarks>
    public async Task PublishBatchAsync<T>(IEnumerable<T> messages, PublishContext context, CancellationToken cancellationToken = default)
    {
        // 매개변수 유효성 검사
        ArgumentNullException.ThrowIfNull(messages);
        ArgumentNullException.ThrowIfNull(context);
        ObjectDisposedException.ThrowIf(_disposed, this);

        // 메시지 목록 변환
        var messageList = messages.ToList();
        if (messageList.Count == 0)
        {
            _logger.LogDebug("배치 발행: 메시지가 없음");
            return;
        }

        // 채널 준비
        await EnsureChannelAsync(cancellationToken);

        var publishedCount = 0;

        try
        {
            var exchangeName = context.ExchangeName ?? _options.DefaultExchange ?? "";

            _logger.LogDebug("배치 발행 시작: MessageCount={Count}, Exchange={Exchange}, RoutingKey={RoutingKey}",
                messageList.Count, exchangeName, context.RoutingKey);

            // 발행 확인이 요청된 경우 timeout 설정
            CancellationToken publishCancellationToken = cancellationToken;
            if (context.WaitForConfirm && _options.ConfirmSelect && context.Timeout.HasValue)
            {
                var timeoutCts = new CancellationTokenSource(context.Timeout.Value);
                var combinedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);
                publishCancellationToken = combinedCts.Token;
            }

            // 모든 메시지를 순차적으로 발행
            foreach (var message in messageList)
            {
                cancellationToken.ThrowIfCancellationRequested();

                var body = SerializeMessage(message);
                var properties = CreateBasicProperties(context.Properties);

                // RabbitMQ 7.x에서 비동기로 변경
                await _channel!.BasicPublishAsync(
                    exchange: exchangeName,
                    routingKey: context.RoutingKey,
                    basicProperties: properties,
                    body: body,
                    mandatory: false,
                    cancellationToken: publishCancellationToken);

                publishedCount++;
            }

            _logger.LogInformation("배치 메시지 발행 성공: {Count}개 메시지", publishedCount);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "배치 메시지 발행 실패: 발행됨 {Published}/{Total}",
                publishedCount, messageList.Count);

            throw new PublishException($"배치 메시지 발행 실패: {publishedCount}/{messageList.Count}", ex);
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
    /// 기존 채널이 비활성 상태인 경우 정리하고 새로 생성합니다.
    /// Exchange 선언도 이 메서드에서 수행됩니다.
    /// RabbitMQ 7.x에서는 CreateChannelOptions를 통해 Publisher Confirmation을 활성화합니다.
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
        if (_channel != null)
        {
            await _channel.DisposeAsync();
        }
        _connection?.Dispose();

        // 새 연결 및 채널 생성
        _connection = await _connectionManager.GetConnectionAsync(cancellationToken);

        // RabbitMQ 7.x에서는 CreateChannelOptions를 통해 Publisher Confirmation 설정
        CreateChannelOptions? channelOptions = null;
        if (_options.ConfirmSelect)
        {
            channelOptions = new CreateChannelOptions(
                publisherConfirmationsEnabled: true,
                publisherConfirmationTrackingEnabled: true
            );
            _logger.LogDebug("발행 확인 모드로 채널 생성");
        }

        _channel = channelOptions != null
            ? await _connection.CreateChannelAsync(channelOptions, cancellationToken)
            : await _connection.CreateChannelAsync(cancellationToken: cancellationToken);

        // 기본 Exchange 선언 (RabbitMQ 7.x에서 비동기로 변경)
        if (!string.IsNullOrEmpty(_options.DefaultExchange))
        {
            await _channel.ExchangeDeclareAsync(
                exchange: _options.DefaultExchange,
                type: _options.ExchangeType.ToString().ToLowerInvariant(),
                durable: _options.Durable,
                autoDelete: _options.AutoDelete,
                arguments: null,
                noWait: false,
                cancellationToken: cancellationToken);

            _logger.LogDebug("Exchange 선언됨: {Exchange} (Type: {Type})",
                _options.DefaultExchange, _options.ExchangeType);
        }

        _logger.LogDebug("채널 준비 완료");
    }

    /// <summary>
    /// 객체를 JSON으로 직렬화하여 바이트 배열로 변환합니다.
    /// </summary>
    /// <typeparam name="T">직렬화할 객체의 타입</typeparam>
    /// <param name="message">직렬화할 객체</param>
    /// <returns>JSON으로 직렬화된 바이트 배열</returns>
    /// <exception cref="JsonException">JSON 직렬화에 실패한 경우</exception>
    /// <remarks>
    /// PublisherOptions에 정의된 JsonSerializerOptions를 사용합니다.
    /// </remarks>
    private byte[] SerializeMessage<T>(T message)
    {
        try
        {
            return JsonSerializer.SerializeToUtf8Bytes(message, _options.JsonSerializerOptions);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "메시지 직렬화 실패: MessageType={MessageType}", typeof(T).Name);
            throw;
        }
    }

    /// <summary>
    /// 메시지 속성을 RabbitMQ BasicProperties로 변환합니다.
    /// </summary>
    /// <param name="properties">변환할 메시지 속성 (null 가능)</param>
    /// <returns>RabbitMQ BasicProperties 객체</returns>
    /// <remarks>
    /// properties가 null인 경우 기본 속성만 설정된 객체를 반환합니다.
    /// 모든 메시지는 기본적으로 지속성(Persistent)이 true로 설정됩니다.
    /// RabbitMQ 7.x에서 BasicProperties를 직접 생성합니다.
    /// </remarks>
    private BasicProperties CreateBasicProperties(MessageProperties? properties)
    {
        // RabbitMQ 7.x에서 BasicProperties를 직접 생성
        var basicProps = new BasicProperties();

        // 기본값: 메시지 지속성 활성화
        basicProps.Persistent = true;

        if (properties == null)
        {
            return basicProps;
        }

        // 선택적 속성들 설정
        if (properties.CorrelationId != null) basicProps.CorrelationId = properties.CorrelationId;
        if (properties.ReplyTo != null) basicProps.ReplyTo = properties.ReplyTo;
        if (properties.MessageId != null) basicProps.MessageId = properties.MessageId;
        if (properties.Type != null) basicProps.Type = properties.Type;
        if (properties.UserId != null) basicProps.UserId = properties.UserId;
        if (properties.AppId != null) basicProps.AppId = properties.AppId;
        if (properties.Priority.HasValue) basicProps.Priority = properties.Priority.Value;

        // 타임스탬프 변환 (RabbitMQ 7.x에서 AmqpTimestamp 생성 방식 동일)
        if (properties.Timestamp.HasValue)
        {
            var unixTimeSeconds = ((DateTimeOffset)properties.Timestamp.Value).ToUnixTimeSeconds();
            basicProps.Timestamp = new AmqpTimestamp(unixTimeSeconds);
        }

        // 만료 시간 설정 (밀리초를 문자열로)
        if (properties.Expiration.HasValue)
        {
            basicProps.Expiration = ((int)properties.Expiration.Value.TotalMilliseconds).ToString();
        }

        // 지속성 설정 재적용
        basicProps.Persistent = properties.Persistent;

        // 헤더 설정 (null 허용성 문제 해결)
        if (properties.Headers?.Count > 0)
        {
            basicProps.Headers = new Dictionary<string, object?>();
            foreach (var header in properties.Headers)
            {
                basicProps.Headers[header.Key] = header.Value;
            }
        }

        return basicProps;
    }

    #endregion

    #region IDisposable Implementation

    /// <summary>
    /// Publisher가 사용하는 모든 리소스를 해제합니다.
    /// </summary>
    /// <remarks>
    /// 채널을 닫고 연결을 연결 관리자에 반환합니다.
    /// 이 메서드는 스레드 안전하며 여러 번 호출되어도 안전합니다.
    /// RabbitMQ 7.x에서 IAsyncDisposable도 고려해야 할 수 있습니다.
    /// </remarks>
    public void Dispose()
    {
        if (_disposed) return;

        _disposed = true;

        // 채널 정리 (RabbitMQ 7.x에서는 DisposeAsync 권장)
        try
        {
            _channel?.Dispose();
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "채널 해제 중 오류 발생");
        }

        // 연결을 풀로 반환
        if (_connection != null)
        {
            _connectionManager.ReturnConnection(_connection);
        }

        _logger.LogDebug("DefaultPublisher 해제 완료");
    }

    /// <summary>
    /// 비동기적으로 Publisher의 리소스를 해제합니다.
    /// </summary>
    /// <returns>해제 완료를 나타내는 Task</returns>
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;

        _disposed = true;

        // 채널 비동기 해제
        if (_channel != null)
        {
            try
            {
                await _channel.DisposeAsync();
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "채널 비동기 해제 중 오류 발생");
            }
        }

        // 연결을 풀로 반환
        if (_connection != null)
        {
            _connectionManager.ReturnConnection(_connection);
        }

        _logger.LogDebug("DefaultPublisher 비동기 해제 완료");
    }

    #endregion
}