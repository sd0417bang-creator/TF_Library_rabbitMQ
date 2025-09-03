namespace SFA.Messaging.RabbitMQ.Core.Models;

/// <summary>
/// RPC 클라이언트 구성을 위한 옵션 클래스입니다.
/// </summary>
/// <remarks>
/// RPC 호출의 타임아웃, 응답 큐 설정, 요청 Exchange 설정 등을 구성할 수 있습니다.
/// </remarks>
public class RpcOptions
{
    /// <summary>
    /// RPC 호출의 기본 타임아웃 시간입니다.
    /// </summary>
    /// <value>기본 타임아웃 시간. 기본값은 30초입니다.</value>
    /// <remarks>
    /// 개별 RPC 호출에서 타임아웃을 지정하지 않은 경우 이 값이 사용됩니다.
    /// 네트워크 지연과 서버 처리 시간을 고려하여 설정해야 합니다.
    /// </remarks>
    public TimeSpan DefaultTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// 응답을 받을 큐의 이름입니다.
    /// </summary>
    /// <value>응답 큐 이름. null인 경우 자동으로 생성됩니다.</value>
    /// <remarks>
    /// null인 경우 RabbitMQ가 임시 배타적 큐를 생성합니다.
    /// 큐 이름을 직접 지정하면 여러 RPC 클라이언트가 같은 응답 큐를 공유할 수 있습니다.
    /// </remarks>
    public string? ReplyQueueName { get; set; }

    /// <summary>
    /// 요청을 발행할 Exchange 이름입니다.
    /// </summary>
    /// <value>요청 Exchange 이름. null인 경우 기본 Exchange를 사용합니다.</value>
    /// <remarks>
    /// RPC 서버가 바인딩된 Exchange로 요청을 발행합니다.
    /// </remarks>
    public string? RequestExchange { get; set; }
}