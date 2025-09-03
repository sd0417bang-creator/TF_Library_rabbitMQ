using SFA.Messaging.RabbitMQ.Core.Exceptions;

namespace SFA.Messaging.RabbitMQ.Core.Interfaces;

/// <summary>
/// RabbitMQ를 이용한 RPC(Remote Procedure Call) 클라이언트 인터페이스입니다.
/// 동기적인 요청-응답 패턴을 제공합니다.
/// </summary>
/// <remarks>
/// RPC 클라이언트는 임시 응답 큐를 생성하고,
/// 요청 메시지에 correlation ID와 reply-to 헤더를 설정하여
/// 응답을 추적합니다.
/// </remarks>
public interface IRpcClient : IDisposable
{
    /// <summary>
    /// RPC 호출을 수행하고 응답을 대기합니다.
    /// </summary>
    /// <typeparam name="TRequest">요청 메시지의 타입.</typeparam>
    /// <typeparam name="TResponse">응답 메시지의 타입.</typeparam>
    /// <param name="request">서버로 전송할 요청 객체.</param>
    /// <param name="routingKey">요청을 라우팅할 키.</param>
    /// <param name="timeout">응답 대기 시간. default인 경우 기본 타임아웃을 사용합니다.</param>
    /// <param name="cancellationToken">작업 취소를 위한 토큰.</param>
    /// <returns>서버로부터 받은 응답 객체.</returns>
    /// <exception cref="ArgumentNullException">request 또는 routingKey가 null인 경우 발생합니다.</exception>
    /// <exception cref="ArgumentException">routingKey가 빈 문자열인 경우 발생합니다.</exception>
    /// <exception cref="TimeoutException">지정된 시간 내에 응답을 받지 못한 경우 발생합니다.</exception>
    /// <exception cref="MessagingException">RPC 호출 중 오류가 발생한 경우 발생합니다.</exception>
    /// <exception cref="ConnectionException">RabbitMQ 연결에 문제가 있는 경우 발생합니다.</exception>
    /// <exception cref="OperationCanceledException">작업이 취소된 경우 발생합니다.</exception>
    /// <exception cref="ObjectDisposedException">RPC 클라이언트가 이미 해제된 경우 발생합니다.</exception>
    /// <remarks>
    /// 요청과 응답은 모두 JSON으로 직렬화/역직렬화됩니다.
    /// 동시에 여러 RPC 호출을 수행할 수 있으며, 각각 독립적으로 처리됩니다.
    /// timeout이 default인 경우 RpcOptions에서 설정한 기본값을 사용합니다.
    /// </remarks>
    Task<TResponse> CallAsync<TRequest, TResponse>(
        TRequest request,
        string routingKey,
        TimeSpan timeout = default,
        CancellationToken cancellationToken = default);
}