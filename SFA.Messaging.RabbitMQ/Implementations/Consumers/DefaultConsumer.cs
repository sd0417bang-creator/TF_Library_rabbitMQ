using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using SFA.Messaging.RabbitMQ.Core.Exceptions;
using SFA.Messaging.RabbitMQ.Core.Interfaces;
using SFA.Messaging.RabbitMQ.Core.Models;
using System.Text.Json;

namespace SFA.Messaging.RabbitMQ.Implementations.Consumers;

/// <summary>
/// RabbitMQ 메시지 소비를 위한 기본 구현체
/// 메시지 수신, 처리, 확인응답 기능을 제공합니다.
/// </summary>
/// <remarks>
/// 이 클래스는 비동기 메시지 처리를 지원하며,
/// 메시지 처리 결과에 따라 ACK/NACK을 자동으로 처리합니다.
/// RabbitMQ .NET Client 7.x 호환 버전입니다.
/// </remarks>
public class DefaultConsumer : IConsumer
{
    #region Fields

    /// <summary>연결 관리자 인스턴스</summary>
    private readonly IConnectionManager _connectionManager;

    /// <summary>로깅을 위한 ILogger 인스턴스</summary>
    private readonly ILogger<DefaultConsumer> _logger;

    /// <summary>소비자 구성 옵션</summary>
    private readonly ConsumerOptions _options;

    /// <summary>현재 사용 중인 RabbitMQ 연결</summary>
    private IConnection? _connection;

    /// <summary>메시지 수신을 위한 채널 (RabbitMQ 7.x에서 IModel → IChannel로 변경)</summary>
    private IChannel? _channel;

    /// <summary>비동기 메시지 소비자</summary>
    private AsyncEventingBasicConsumer? _consumer;

    /// <summary>객체 해제 상태를 나타내는 플래그</summary>
    private volatile bool _disposed;

    /// <summary>소비자가 현재 실행 중인지 나타내는 플래그</summary>
    private volatile bool _consuming;

    /// <summary>현재 소비자 태그</summary>
    private string? _consumerTag;

    #endregion

    #region Events

    /// <summary>
    /// 메시지가 수신될 때 발생하는 이벤트
    /// </summary>
    /// <remarks>
    /// SFA.Messaging.RabbitMQ.Core.Models.ConsumerEventArgs에는 라우팅 키와 메시지 타입 정보가 포함됩니다.
    /// </remarks>
    public event EventHandler<SFA.Messaging.RabbitMQ.Core.Models.ConsumerEventArgs>? MessageReceived;

    #endregion

    #region Constructor

    /// <summary>
    /// DefaultConsumer의 새 인스턴스를 초기화합니다.
    /// </summary>
    /// <param name="connectionManager">연결 관리자</param>
    /// <param name="logger">로깅을 위한 ILogger 인스턴스</param>
    /// <param name="options">소비자 구성 옵션</param>
    /// <exception cref="ArgumentNullException">매개변수 중 하나가 null인 경우</exception>
    public DefaultConsumer(
        IConnectionManager connectionManager,
        ILogger<DefaultConsumer> logger,
        ConsumerOptions options)
    {
        _connectionManager = connectionManager ?? throw new ArgumentNullException(nameof(connectionManager));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _options = options ?? throw new ArgumentNullException(nameof(options));

        _logger.LogDebug("DefaultConsumer 초기화됨");
    }

    #endregion

    #region Public Methods

    /// <summary>
    /// 지정된 메시지 핸들러로 메시지 소비를 시작합니다.
    /// </summary>
    /// <typeparam name="T">소비할 메시지의 타입</typeparam>
    /// <param name="messageHandler">메시지를 처리할 핸들러 함수</param>
    /// <param name="cancellationToken">작업 취소를 위한 토큰</param>
    /// <returns>소비 시작 완료를 나타내는 Task</returns>
    /// <exception cref="ArgumentNullException">messageHandler가 null인 경우</exception>
    /// <exception cref="ObjectDisposedException">Consumer가 이미 해제된 경우</exception>
    /// <exception cref="InvalidOperationException">Consumer가 이미 시작된 경우</exception>
    /// <exception cref="ConnectionException">연결 또는 채널 생성에 실패한 경우</exception>
    /// <remarks>
    /// 메시지 핸들러는 비동기적으로 호출되며, 처리 결과에 따라 ACK/NACK이 자동으로 처리됩니다.
    /// </remarks>
    public async Task StartAsync<T>(Func<MessageContext<T>, Task<ProcessingResult>> messageHandler, CancellationToken cancellationToken = default)
    {
        // 매개변수 유효성 검사
        ArgumentNullException.ThrowIfNull(messageHandler);
        ObjectDisposedException.ThrowIf(_disposed, this);

        if (_consuming)
        {
            throw new InvalidOperationException("Consumer가 이미 시작됨");
        }

        // 채널 준비
        await EnsureChannelAsync(cancellationToken);

        // 비동기 소비자 생성 및 설정
        _consumer = new AsyncEventingBasicConsumer(_channel!);

        // RabbitMQ 7.x에서 Received → ReceivedAsync로 변경
        _consumer.ReceivedAsync += async (sender, args) =>
        {
            await HandleMessageAsync(args, messageHandler);
        };

        // 큐 이름 결정
        var queueName = _options.QueueName ?? "default-queue";

        // 소비 시작 (RabbitMQ 7.x에서 비동기로 변경)
        // IChannelExtensions.BasicConsumeAsync 확장 메서드 사용
        _consumerTag = await _channel!.BasicConsumeAsync(
            queue: queueName,
            autoAck: _options.AutoAck,
            consumer: _consumer,
            cancellationToken: cancellationToken);

        _consuming = true;

        _logger.LogInformation("Consumer 시작됨: Queue={QueueName}, AutoAck={AutoAck}, PrefetchCount={PrefetchCount}, ConsumerTag={ConsumerTag}",
            queueName, _options.AutoAck, _options.PrefetchCount, _consumerTag);
    }

    /// <summary>
    /// 메시지 소비를 중지합니다.
    /// </summary>
    /// <param name="cancellationToken">작업 취소를 위한 토큰</param>
    /// <returns>소비 중지 완료를 나타내는 Task</returns>
    /// <remarks>
    /// 진행 중인 메시지 처리가 완료될 때까지 대기하지 않고 즉시 소비를 중지합니다.
    /// </remarks>
    public async Task StopAsync(CancellationToken cancellationToken = default)
    {
        if (!_consuming)
        {
            _logger.LogDebug("Consumer가 실행 중이 아님");
            return;
        }

        _consuming = false;

        // 소비자 취소 (RabbitMQ 7.x에서 비동기로 변경)
        if (!string.IsNullOrEmpty(_consumerTag) && _channel != null)
        {
            try
            {
                await _channel.BasicCancelAsync(_consumerTag, false, cancellationToken);
                _logger.LogDebug("Consumer 취소됨: Tag={ConsumerTag}", _consumerTag);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Consumer 취소 중 오류 발생");
            }
        }

        _consumerTag = null;
        _logger.LogInformation("Consumer 중지됨");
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
    /// Queue 선언, QoS 설정, Exchange 바인딩도 이 메서드에서 수행됩니다.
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
        _channel = await _connection.CreateChannelAsync(cancellationToken: cancellationToken);

        // QoS 설정 (prefetch count) - RabbitMQ 7.x에서 비동기로 변경
        await _channel.BasicQosAsync(0, _options.PrefetchCount, false, cancellationToken);
        _logger.LogDebug("QoS 설정됨: PrefetchCount={PrefetchCount}", _options.PrefetchCount);

        // Queue 선언 (RabbitMQ 7.x에서 비동기로 변경)
        var queueName = _options.QueueName ?? "default-queue";
        await _channel.QueueDeclareAsync(
            queue: queueName,
            durable: _options.Durable,
            exclusive: _options.Exclusive,
            autoDelete: _options.AutoDelete,
            arguments: null,
            noWait: false,
            cancellationToken: cancellationToken);

        _logger.LogDebug("Queue 선언됨: {QueueName} (Durable: {Durable}, Exclusive: {Exclusive})",
            queueName, _options.Durable, _options.Exclusive);

        // Exchange 바인딩 (필요한 경우)
        if (!string.IsNullOrEmpty(_options.ExchangeName))
        {
            // Exchange 선언 (RabbitMQ 7.x에서 비동기로 변경)
            await _channel.ExchangeDeclareAsync(
                exchange: _options.ExchangeName,
                type: _options.ExchangeType.ToString().ToLowerInvariant(),
                durable: _options.Durable,
                autoDelete: _options.AutoDelete,
                arguments: null,
                noWait: false,
                cancellationToken: cancellationToken);

            _logger.LogDebug("Exchange 선언됨: {Exchange} (Type: {Type})",
                _options.ExchangeName, _options.ExchangeType);

            // 각 라우팅 키에 대해 바인딩 수행 (RabbitMQ 7.x에서 비동기로 변경)
            foreach (var routingKey in _options.RoutingKeys)
            {
                await _channel.QueueBindAsync(
                    queue: queueName,
                    exchange: _options.ExchangeName,
                    routingKey: routingKey,
                    arguments: null,
                    noWait: false,
                    cancellationToken: cancellationToken);

                _logger.LogDebug("Queue 바인딩됨: Queue={Queue}, Exchange={Exchange}, RoutingKey={RoutingKey}",
                    queueName, _options.ExchangeName, routingKey);
            }
        }

        _logger.LogDebug("채널 준비 완료");
    }

    /// <summary>
    /// 수신된 메시지를 처리합니다.
    /// </summary>
    /// <typeparam name="T">메시지 타입</typeparam>
    /// <param name="args">RabbitMQ에서 전달된 메시지 데이터</param>
    /// <param name="messageHandler">메시지를 처리할 핸들러 함수</param>
    /// <returns>메시지 처리 완료를 나타내는 Task</returns>
    /// <remarks>
    /// 이 메서드는 메시지 역직렬화, 핸들러 호출, ACK/NACK 처리를 담당합니다.
    /// 예외 발생 시 자동으로 NACK을 전송하여 메시지를 DLQ로 이동시킵니다.
    /// </remarks>
    private async Task HandleMessageAsync<T>(BasicDeliverEventArgs args, Func<MessageContext<T>, Task<ProcessingResult>> messageHandler)
    {
        var routingKey = args.RoutingKey ?? "";
        var messageType = typeof(T).Name;
        var deliveryTag = args.DeliveryTag;

        // 메시지 수신 이벤트 발생
        try
        {
            MessageReceived?.Invoke(this, new SFA.Messaging.RabbitMQ.Core.Models.ConsumerEventArgs
            {
                RoutingKey = routingKey,
                MessageType = messageType
            });
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "MessageReceived 이벤트 핸들러에서 오류 발생");
        }

        _logger.LogDebug("메시지 처리 시작: RoutingKey={RoutingKey}, MessageType={MessageType}, DeliveryTag={DeliveryTag}",
            routingKey, messageType, deliveryTag);

        try
        {
            // 메시지 역직렬화
            var message = DeserializeMessage<T>(args.Body.ToArray());

            // 메시지 컨텍스트 생성
            var context = new MessageContext<T>
            {
                Message = message,
                RoutingKey = routingKey,
                Exchange = args.Exchange,
                DeliveryTag = args.DeliveryTag,
                Properties = ConvertProperties(args.BasicProperties)
            };

            // 메시지 핸들러 호출
            var result = await messageHandler(context);

            // AutoAck이 비활성화된 경우에만 수동으로 ACK/NACK 처리
            if (!_options.AutoAck)
            {
                await HandleProcessingResult(result, args.DeliveryTag);
            }

            _logger.LogDebug("메시지 처리 완료: RoutingKey={RoutingKey}, 결과={Result}, DeliveryTag={DeliveryTag}",
                routingKey, result, deliveryTag);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "메시지 처리 중 오류: RoutingKey={RoutingKey}, MessageType={MessageType}, DeliveryTag={DeliveryTag}",
                routingKey, messageType, deliveryTag);

            // AutoAck이 비활성화된 경우 NACK 전송 (requeue = false, DLQ로 이동)
            if (!_options.AutoAck)
            {
                try
                {
                    await _channel!.BasicNackAsync(args.DeliveryTag, false, false);
                    _logger.LogDebug("메시지 NACK됨 (DLQ로 이동): DeliveryTag={DeliveryTag}", deliveryTag);
                }
                catch (Exception nackEx)
                {
                    _logger.LogError(nackEx, "NACK 전송 중 오류 발생: DeliveryTag={DeliveryTag}", deliveryTag);
                }
            }
        }
    }

    /// <summary>
    /// 메시지 처리 결과에 따라 적절한 ACK/NACK을 전송합니다.
    /// </summary>
    /// <param name="result">메시지 처리 결과</param>
    /// <param name="deliveryTag">메시지의 delivery tag</param>
    /// <returns>ACK/NACK 처리 완료를 나타내는 Task</returns>
    /// <remarks>
    /// - Success: ACK 전송
    /// - Retry: NACK with requeue=true
    /// - Discard/Failed: NACK with requeue=false (DLQ로 이동)
    /// </remarks>
    private async Task HandleProcessingResult(ProcessingResult result, ulong deliveryTag)
    {
        try
        {
            switch (result)
            {
                case ProcessingResult.Success:
                    await _channel!.BasicAckAsync(deliveryTag, false);
                    _logger.LogDebug("메시지 ACK됨: DeliveryTag={DeliveryTag}", deliveryTag);
                    break;

                case ProcessingResult.Retry:
                    await _channel!.BasicNackAsync(deliveryTag, false, true); // requeue
                    _logger.LogDebug("메시지 NACK됨 (재시도): DeliveryTag={DeliveryTag}", deliveryTag);
                    break;

                case ProcessingResult.Discard:
                case ProcessingResult.Failed:
                    await _channel!.BasicNackAsync(deliveryTag, false, false); // DLQ로 이동
                    _logger.LogDebug("메시지 NACK됨 (폐기/실패): DeliveryTag={DeliveryTag}, Result={Result}",
                        deliveryTag, result);
                    break;

                default:
                    _logger.LogWarning("알 수 없는 처리 결과: {Result}, DeliveryTag={DeliveryTag}", result, deliveryTag);
                    await _channel!.BasicNackAsync(deliveryTag, false, false);
                    break;
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "ACK/NACK 처리 중 오류 발생: Result={Result}, DeliveryTag={DeliveryTag}",
                result, deliveryTag);
        }
    }

    /// <summary>
    /// 바이트 배열을 지정된 타입의 객체로 역직렬화합니다.
    /// </summary>
    /// <typeparam name="T">역직렬화할 타입</typeparam>
    /// <param name="body">JSON 바이트 배열</param>
    /// <returns>역직렬화된 객체</returns>
    /// <exception cref="ConsumeException">역직렬화에 실패한 경우</exception>
    /// <remarks>
    /// JSON 역직렬화에 camelCase 네이밍 정책을 사용합니다.
    /// </remarks>
    private static T DeserializeMessage<T>(byte[] body)
    {
        try
        {
            var json = System.Text.Encoding.UTF8.GetString(body);

            var result = JsonSerializer.Deserialize<T>(json, new JsonSerializerOptions
            {
                PropertyNamingPolicy = JsonNamingPolicy.CamelCase
            });

            // null 허용성 문제 해결: 명시적 null 체크 및 예외 처리
            if (result == null)
            {
                throw new ConsumeException("역직렬화 결과가 null입니다");
            }

            return result;
        }
        catch (JsonException ex)
        {
            throw new ConsumeException("메시지 역직렬화 실패", ex);
        }
        catch (Exception ex)
        {
            throw new ConsumeException("메시지 처리 중 예상치 못한 오류 발생", ex);
        }
    }

    /// <summary>
    /// RabbitMQ IReadOnlyBasicProperties를 MessageProperties로 변환합니다.
    /// </summary>
    /// <param name="basicProperties">RabbitMQ IReadOnlyBasicProperties (null 가능)</param>
    /// <returns>변환된 MessageProperties 또는 null</returns>
    /// <remarks>
    /// basicProperties가 null인 경우 null을 반환합니다.
    /// RabbitMQ 7.x에서 IBasicProperties → IReadOnlyBasicProperties로 변경되었으며,
    /// IsSetTimestamp(), IsSetPriority() 메서드가 제거되었습니다.
    /// </remarks>
    private static MessageProperties? ConvertProperties(IReadOnlyBasicProperties? basicProperties)
    {
        if (basicProperties == null) return null;

        // Headers 변환 처리 - null 허용성 문제 해결
        Dictionary<string, object>? headers = null;
        if (basicProperties.Headers != null)
        {
            headers = new Dictionary<string, object>();
            foreach (var header in basicProperties.Headers)
            {
                if (header.Value != null)
                {
                    headers[header.Key] = header.Value;
                }
            }
        }

        return new MessageProperties
        {
            CorrelationId = basicProperties.CorrelationId,
            ReplyTo = basicProperties.ReplyTo,
            MessageId = basicProperties.MessageId,
            Type = basicProperties.Type,
            UserId = basicProperties.UserId,
            AppId = basicProperties.AppId,
            Priority = basicProperties.Priority,
            Timestamp = basicProperties.Timestamp.UnixTime > 0 ?
                DateTimeOffset.FromUnixTimeSeconds(basicProperties.Timestamp.UnixTime).DateTime : null,
            Persistent = basicProperties.Persistent,
            Headers = headers
        };
    }

    #endregion

    #region IDisposable Implementation

    /// <summary>
    /// Consumer가 사용하는 모든 리소스를 해제합니다.
    /// </summary>
    /// <remarks>
    /// 소비를 중지하고 채널을 닫고 연결을 연결 관리자에 반환합니다.
    /// 이 메서드는 스레드 안전하며 여러 번 호출되어도 안전합니다.
    /// </remarks>
    public void Dispose()
    {
        if (_disposed) return;

        _disposed = true;

        // 소비 중지
        try
        {
            StopAsync().GetAwaiter().GetResult();
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Consumer 중지 중 오류 발생");
        }

        // 리소스 정리
        _consumer = null;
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

        _logger.LogDebug("DefaultConsumer 해제 완료");
    }

    /// <summary>
    /// 비동기적으로 Consumer의 리소스를 해제합니다.
    /// </summary>
    /// <returns>해제 완료를 나타내는 Task</returns>
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;

        _disposed = true;

        // 소비 중지
        try
        {
            await StopAsync();
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Consumer 중지 중 오류 발생");
        }

        // 리소스 정리
        _consumer = null;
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

        _logger.LogDebug("DefaultConsumer 비동기 해제 완료");
    }

    #endregion
}