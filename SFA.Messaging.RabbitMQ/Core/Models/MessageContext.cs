namespace SFA.Messaging.RabbitMQ.Core.Models;

/// <summary>
/// 수신된 메시지의 컨텍스트 정보를 담는 제네릭 클래스입니다.
/// </summary>
/// <typeparam name="T">메시지 본문의 타입.</typeparam>
/// <remarks>
/// 소비자에서 메시지를 처리할 때 필요한 모든 메타데이터와 
/// 역직렬화된 메시지 본문을 포함합니다.
/// </remarks>
public class MessageContext<T>
{
    /// <summary>
    /// 역직렬화된 메시지 본문입니다.
    /// </summary>
    /// <value>지정된 타입 T로 역직렬화된 메시지 객체.</value>
    /// <remarks>
    /// JSON에서 타입 T로 역직렬화된 실제 메시지 내용입니다.
    /// 역직렬화에 실패한 경우 ConsumeException이 발생합니다.
    /// </remarks>
    public required T Message { get; set; }

    /// <summary>
    /// 메시지의 라우팅 키입니다.
    /// </summary>
    /// <value>메시지가 발행될 때 사용된 라우팅 키.</value>
    /// <remarks>
    /// 메시지 처리 로직에서 라우팅 키에 따른 분기 처리가 필요한 경우 사용합니다.
    /// </remarks>
    public required string RoutingKey { get; set; }

    /// <summary>
    /// 메시지가 수신된 Exchange 이름입니다.
    /// </summary>
    /// <value>메시지가 발행된 Exchange의 이름.</value>
    /// <remarks>
    /// 여러 Exchange에서 메시지를 수신하는 경우 출처를 구분하는 데 사용합니다.
    /// </remarks>
    public required string Exchange { get; set; }

    /// <summary>
    /// 메시지의 배달 태그입니다.
    /// </summary>
    /// <value>RabbitMQ에서 부여한 고유한 배달 태그.</value>
    /// <remarks>
    /// ACK/NACK 처리 시 메시지를 식별하는 데 사용됩니다.
    /// 이 값은 채널별로 고유하며 순차적으로 증가합니다.
    /// </remarks>
    public required ulong DeliveryTag { get; set; }

    /// <summary>
    /// 메시지의 추가 속성들입니다.
    /// </summary>
    /// <value>메시지와 함께 전송된 메타데이터.</value>
    /// <remarks>
    /// correlation ID, 타임스탬프, 우선순위 등의 정보가 포함될 수 있습니다.
    /// 발행 시 설정하지 않았다면 null일 수 있습니다.
    /// </remarks>
    public MessageProperties? Properties { get; set; }

    /// <summary>
    /// 메시지가 수신된 시간입니다.
    /// </summary>
    /// <value>메시지 수신 시간 (UTC).</value>
    /// <remarks>
    /// 메시지 처리 시간을 측정하거나 타임아웃 처리에 사용할 수 있습니다.
    /// </remarks>
    public DateTime ReceivedAt { get; set; } = DateTime.UtcNow;

    /// <summary>
    /// 현재까지의 재시도 횟수입니다.
    /// </summary>
    /// <value>메시지 처리 재시도 횟수.</value>
    /// <remarks>
    /// Dead Letter Queue에서 다시 처리되는 메시지의 경우 
    /// 재시도 횟수가 증가합니다.
    /// 최대 재시도 횟수 제한에 사용됩니다.
    /// </remarks>
    public int RetryCount { get; set; }
}