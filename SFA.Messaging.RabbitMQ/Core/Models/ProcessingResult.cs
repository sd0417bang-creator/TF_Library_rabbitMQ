namespace SFA.Messaging.RabbitMQ.Core.Models;

/// <summary>
/// 메시지 처리 결과를 나타내는 열거형입니다.
/// </summary>
/// <remarks>
/// 소비자의 메시지 핸들러에서 반환하여 메시지 처리 결과를 알리고,
/// ACK/NACK/REJECT 동작을 제어합니다.
/// </remarks>
public enum ProcessingResult
{
    /// <summary>
    /// 메시지가 성공적으로 처리되었습니다.
    /// 메시지는 ACK 처리되고 큐에서 제거됩니다.
    /// </summary>
    Success,

    /// <summary>
    /// 일시적 오류로 인해 재시도가 필요합니다.
    /// 메시지는 NACK 처리되고 재시도 로직에 따라 다시 처리됩니다.
    /// 최대 재시도 횟수에 도달하면 Dead Letter Queue로 이동됩니다.
    /// </summary>
    Retry,

    /// <summary>
    /// 메시지를 처리할 수 없지만 재시도하지 않고 폐기합니다.
    /// 메시지는 ACK 처리되어 큐에서 제거됩니다.
    /// 잘못된 형식이나 처리할 수 없는 메시지에 사용합니다.
    /// </summary>
    Discard,

    /// <summary>
    /// 메시지 처리에 실패했습니다.
    /// 메시지는 REJECT 처리되고 Dead Letter Queue로 즉시 이동됩니다.
    /// 복구 불가능한 오류나 비즈니스 룰 위반 시 사용합니다.
    /// </summary>
    Failed
}