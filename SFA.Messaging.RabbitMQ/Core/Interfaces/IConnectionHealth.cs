namespace SFA.Messaging.RabbitMQ.Core.Interfaces;

/// <summary>
/// RabbitMQ 연결 상태 모니터링 인터페이스입니다.
/// 실시간 연결 상태 정보와 상태 변경 이벤트를 제공합니다.
/// </summary>
/// <remarks>
/// 헬스 체크, 모니터링, 알림 시스템과 통합하여 사용할 수 있습니다.
/// 연결 상태는 주기적으로 확인되며, 변경 시 이벤트가 발생합니다.
/// </remarks>
public interface IConnectionHealth : IDisposable
{
    /// <summary>
    /// 현재 연결이 정상 상태인지 나타내는 값입니다.
    /// </summary>
    /// <value>연결이 정상이면 true, 그렇지 않으면 false.</value>
    /// <remarks>
    /// 이 속성은 마지막 헬스 체크 결과를 나타냅니다.
    /// 실시간으로 업데이트되며, 스레드 안전하게 접근할 수 있습니다.
    /// </remarks>
    bool IsHealthy { get; }

    /// <summary>
    /// 마지막으로 발생한 오류 정보입니다.
    /// </summary>
    /// <value>마지막 오류 메시지. 오류가 없으면 null.</value>
    /// <remarks>
    /// 연결이 정상 상태로 복구되면 이 값은 null로 초기화됩니다.
    /// 디버깅과 문제 해결에 유용한 정보를 제공합니다.
    /// </remarks>
    string? LastError { get; }

    /// <summary>
    /// 연결 상태가 변경될 때 발생하는 이벤트입니다.
    /// </summary>
    /// <remarks>
    /// 이벤트 인자의 bool 값은 새로운 건강 상태를 나타냅니다 (true: 정상, false: 비정상).
    /// 이 이벤트를 구독하여 연결 상태 변화에 실시간으로 대응할 수 있습니다.
    /// 이벤트 핸들러에서 예외가 발생해도 다른 핸들러의 실행에 영향을 주지 않습니다.
    /// </remarks>
    event EventHandler<bool>? HealthChanged;
}