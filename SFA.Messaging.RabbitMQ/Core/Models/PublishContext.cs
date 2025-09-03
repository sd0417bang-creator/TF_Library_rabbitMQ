namespace SFA.Messaging.RabbitMQ.Core.Models;

/// <summary>
/// 메시지 발행 컨텍스트 정보를 담는 클래스입니다.
/// </summary>
/// <remarks>
/// 메시지 발행 시 필요한 라우팅 정보와 Exchange 설정,
/// 메시지 속성 등을 포함합니다.
/// </remarks>
public class PublishContext
{
    /// <summary>
    /// 메시지를 라우팅할 키입니다.
    /// </summary>
    /// <value>라우팅 키 문자열.</value>
    /// <remarks>
    /// Exchange 타입에 따라 다르게 해석됩니다:
    /// - Direct: 정확한 키 매칭
    /// - Topic: 패턴 매칭 (*, # 와일드카드 사용)
    /// - Fanout: 무시됨
    /// - Headers: 무시됨 (헤더로 라우팅)
    /// </remarks>
    public required string RoutingKey { get; set; }

    /// <summary>
    /// 메시지를 발행할 Exchange 이름입니다.
    /// </summary>
    /// <value>Exchange 이름. null인 경우 기본 Exchange를 사용합니다.</value>
    /// <remarks>
    /// null이거나 빈 문자열인 경우 RabbitMQ 기본 Exchange("")를 사용합니다.
    /// 존재하지 않는 Exchange인 경우 발행 시 오류가 발생할 수 있습니다.
    /// </remarks>
    public string? ExchangeName { get; set; }

    /// <summary>
    /// Exchange의 타입입니다.
    /// </summary>
    /// <value>Exchange 타입. 기본값은 Direct입니다.</value>
    /// <remarks>
    /// Exchange 생성 시에만 사용되며, 이미 존재하는 Exchange의 타입과 
    /// 일치하지 않으면 오류가 발생할 수 있습니다.
    /// </remarks>
    public ExchangeType ExchangeType { get; set; } = ExchangeType.Direct;

    /// <summary>
    /// 메시지의 추가 속성들입니다.
    /// </summary>
    /// <value>메시지 속성 객체. null인 경우 기본 속성을 사용합니다.</value>
    /// <remarks>
    /// correlation ID, 우선순위, 만료시간 등의 메타데이터를 설정할 수 있습니다.
    /// </remarks>
    public MessageProperties? Properties { get; set; }

    /// <summary>
    /// 발행 확인을 대기할지 여부입니다.
    /// </summary>
    /// <value>발행 확인 대기 여부. 기본값은 true입니다.</value>
    /// <remarks>
    /// true인 경우 서버의 확인을 대기하여 메시지가 안전하게 전송되었음을 보장합니다.
    /// false인 경우 성능이 향상되지만 메시지 손실 가능성이 있습니다.
    /// </remarks>
    public bool WaitForConfirm { get; set; } = true;

    /// <summary>
    /// 발행 작업의 타임아웃 시간입니다.
    /// </summary>
    /// <value>타임아웃 시간. null인 경우 무제한 대기합니다.</value>
    /// <remarks>
    /// WaitForConfirm이 true인 경우에만 적용됩니다.
    /// 지정된 시간 내에 확인을 받지 못하면 TimeoutException이 발생합니다.
    /// </remarks>
    public TimeSpan? Timeout { get; set; }
}

/// <summary>
/// Exchange 타입을 나타내는 열거형입니다.
/// </summary>
public enum ExchangeType
{
    /// <summary>
    /// Direct Exchange: 라우팅 키가 정확히 일치하는 큐로 메시지를 전송합니다.
    /// </summary>
    Direct,

    /// <summary>
    /// Topic Exchange: 라우팅 키 패턴에 일치하는 큐로 메시지를 전송합니다.
    /// 와일드카드 문자 '*'(한 단어)와 '#'(0개 이상의 단어)를 지원합니다.
    /// </summary>
    Topic,

    /// <summary>
    /// Fanout Exchange: 바인딩된 모든 큐로 메시지를 전송합니다.
    /// 라우팅 키는 무시됩니다.
    /// </summary>
    Fanout,

    /// <summary>
    /// Headers Exchange: 메시지 헤더를 기반으로 라우팅합니다.
    /// 라우팅 키는 무시되고 x-match 헤더에 따라 매칭됩니다.
    /// </summary>
    Headers
}