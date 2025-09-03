namespace SFA.Messaging.RabbitMQ.Core.Models;

/// <summary>
/// 메시지의 속성 정보를 담는 클래스입니다.
/// AMQP 기본 속성들과 사용자 정의 헤더를 포함합니다.
/// </summary>
/// <remarks>
/// RabbitMQ의 AMQP 메시지 속성에 대응되는 .NET 클래스입니다.
/// 메시지 추적, 라우팅, 우선순위 처리 등에 사용됩니다.
/// </remarks>
public class MessageProperties
{
    /// <summary>
    /// 상관관계 식별자입니다.
    /// </summary>
    /// <value>메시지를 연관짓기 위한 식별자. null이면 설정되지 않습니다.</value>
    /// <remarks>
    /// RPC 패턴에서 요청과 응답을 매칭하거나,
    /// 관련된 메시지들을 그룹화하는 데 사용됩니다.
    /// </remarks>
    public string? CorrelationId { get; set; }

    /// <summary>
    /// 응답을 받을 큐의 이름입니다.
    /// </summary>
    /// <value>응답 큐 이름. null이면 응답이 필요 없습니다.</value>
    /// <remarks>
    /// RPC 패턴에서 클라이언트가 응답을 받을 큐를 지정합니다.
    /// 보통 임시 큐 이름이나 콜백 큐 이름이 설정됩니다.
    /// </remarks>
    public string? ReplyTo { get; set; }

    /// <summary>
    /// 메시지의 고유 식별자입니다.
    /// </summary>
    /// <value>메시지 ID. null이면 설정되지 않습니다.</value>
    /// <remarks>
    /// 메시지 중복 제거나 추적에 사용할 수 있습니다.
    /// 일반적으로 UUID나 기타 고유 문자열을 사용합니다.
    /// </remarks>
    public string? MessageId { get; set; }

    /// <summary>
    /// 메시지 생성 시간입니다.
    /// </summary>
    /// <value>메시지가 생성된 시간. null이면 설정되지 않습니다.</value>
    /// <remarks>
    /// 메시지의 생성 시점을 추적하거나 만료 처리에 사용할 수 있습니다.
    /// </remarks>
    public DateTime? Timestamp { get; set; }

    /// <summary>
    /// 메시지의 타입 정보입니다.
    /// </summary>
    /// <value>메시지 타입을 나타내는 문자열. null이면 설정되지 않습니다.</value>
    /// <remarks>
    /// 메시지 본문의 스키마나 버전 정보를 나타내는 데 사용할 수 있습니다.
    /// 예: "OrderCreated.v1", "UserUpdated.v2"
    /// </remarks>
    public string? Type { get; set; }

    /// <summary>
    /// 메시지를 생성한 사용자 ID입니다.
    /// </summary>
    /// <value>사용자 식별자. null이면 설정되지 않습니다.</value>
    /// <remarks>
    /// 보안이나 감사 로그 목적으로 메시지 발행자를 추적하는 데 사용됩니다.
    /// </remarks>
    public string? UserId { get; set; }

    /// <summary>
    /// 메시지를 생성한 애플리케이션 ID입니다.
    /// </summary>
    /// <value>애플리케이션 식별자. null이면 설정되지 않습니다.</value>
    /// <remarks>
    /// 어떤 애플리케이션에서 메시지를 발행했는지 추적하는 데 사용됩니다.
    /// </remarks>
    public string? AppId { get; set; }

    /// <summary>
    /// 메시지의 우선순위입니다.
    /// </summary>
    /// <value>우선순위 값 (0-255). null이면 기본 우선순위를 사용합니다.</value>
    /// <remarks>
    /// 높은 값일수록 높은 우선순위를 의미합니다.
    /// 큐에서 Priority Queue 기능이 활성화되어 있어야 효과가 있습니다.
    /// </remarks>
    public byte? Priority { get; set; }

    /// <summary>
    /// 메시지의 만료 시간입니다.
    /// </summary>
    /// <value>메시지 만료까지의 시간. null이면 만료되지 않습니다.</value>
    /// <remarks>
    /// 설정된 시간이 지나면 메시지는 자동으로 삭제되거나 Dead Letter Queue로 이동됩니다.
    /// 실시간성이 중요한 메시지에 사용할 수 있습니다.
    /// </remarks>
    public TimeSpan? Expiration { get; set; }

    /// <summary>
    /// 메시지의 영속성 여부입니다.
    /// </summary>
    /// <value>true이면 디스크에 저장, false이면 메모리에만 저장. 기본값은 true입니다.</value>
    /// <remarks>
    /// true로 설정하면 서버 재시작 후에도 메시지가 보존됩니다.
    /// false로 설정하면 성능이 향상되지만 메시지 손실 위험이 있습니다.
    /// </remarks>
    public bool Persistent { get; set; } = true;

    /// <summary>
    /// 사용자 정의 헤더들입니다.
    /// </summary>
    /// <value>키-값 쌍의 헤더 정보. null이면 사용자 정의 헤더가 없습니다.</value>
    /// <remarks>
    /// 애플리케이션별로 필요한 메타데이터를 추가할 수 있습니다.
    /// Headers Exchange에서 라우팅 조건으로도 사용될 수 있습니다.
    /// </remarks>
    public Dictionary<string, object>? Headers { get; set; }
}