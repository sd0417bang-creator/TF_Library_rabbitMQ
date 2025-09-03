using SFA.Messaging.RabbitMQ.Core.Exceptions;
using SFA.Messaging.RabbitMQ.Core.Models;

namespace SFA.Messaging.RabbitMQ.Core.Interfaces;

/// <summary>
/// RabbitMQ 메시지 발행자 인터페이스입니다.
/// 단일 메시지 및 배치 메시지 발행 기능을 제공합니다.
/// </summary>
/// <remarks>
/// 발행자는 Exchange와 라우팅 키를 사용하여 메시지를 전송합니다.
/// 발행 확인(Publisher Confirms) 기능을 지원하여 메시지 전송 성공 여부를 확인할 수 있습니다.
/// </remarks>
public interface IPublisher : IDisposable, IAsyncDisposable
{
    /// <summary>
    /// 단일 메시지를 비동기적으로 발행합니다.
    /// </summary>
    /// <typeparam name="T">발행할 메시지의 타입.</typeparam>
    /// <param name="message">발행할 메시지 객체.</param>
    /// <param name="context">메시지 발행 컨텍스트 정보.</param>
    /// <param name="cancellationToken">작업 취소를 위한 토큰.</param>
    /// <returns>발행 작업을 나타내는 Task.</returns>
    /// <exception cref="ArgumentNullException">message 또는 context가 null인 경우 발생합니다.</exception>
    /// <exception cref="PublishException">메시지 발행 중 오류가 발생한 경우 발생합니다.</exception>
    /// <exception cref="ConnectionException">RabbitMQ 연결에 문제가 있는 경우 발생합니다.</exception>
    /// <exception cref="OperationCanceledException">작업이 취소된 경우 발생합니다.</exception>
    /// <exception cref="ObjectDisposedException">발행자가 이미 해제된 경우 발생합니다.</exception>
    /// <remarks>
    /// 메시지는 JSON으로 직렬화되어 전송됩니다.
    /// WaitForConfirm이 true인 경우 발행 확인을 대기합니다.
    /// </remarks>
    Task PublishAsync<T>(T message, PublishContext context, CancellationToken cancellationToken = default);

    /// <summary>
    /// 여러 메시지를 배치로 비동기적으로 발행합니다.
    /// </summary>
    /// <typeparam name="T">발행할 메시지의 타입.</typeparam>
    /// <param name="messages">발행할 메시지들의 컬렉션.</param>
    /// <param name="context">메시지 발행 컨텍스트 정보.</param>
    /// <param name="cancellationToken">작업 취소를 위한 토큰.</param>
    /// <returns>배치 발행 작업을 나타내는 Task.</returns>
    /// <exception cref="ArgumentNullException">messages 또는 context가 null인 경우 발생합니다.</exception>
    /// <exception cref="ArgumentException">messages가 비어있는 경우 발생합니다.</exception>
    /// <exception cref="PublishException">배치 발행 중 오류가 발생한 경우 발생합니다.</exception>
    /// <exception cref="ConnectionException">RabbitMQ 연결에 문제가 있는 경우 발생합니다.</exception>
    /// <exception cref="OperationCanceledException">작업이 취소된 경우 발생합니다.</exception>
    /// <exception cref="ObjectDisposedException">발행자가 이미 해제된 경우 발생합니다.</exception>
    /// <remarks>
    /// 배치 발행은 성능을 향상시키기 위해 여러 메시지를 한 번에 처리합니다.
    /// 모든 메시지는 동일한 컨텍스트 설정을 사용합니다.
    /// </remarks>
    Task PublishBatchAsync<T>(IEnumerable<T> messages, PublishContext context, CancellationToken cancellationToken = default);

    /// <summary>
    /// 메시지 발행 확인 결과를 알리는 이벤트입니다.
    /// </summary>
    /// <remarks>
    /// 이 이벤트는 Publisher Confirms가 활성화된 경우에만 발생합니다.
    /// 메시지 발행의 성공/실패 여부와 관련 정보를 제공합니다.
    /// 이벤트 핸들러에서 예외가 발생해도 다른 핸들러의 실행에 영향을 주지 않습니다.
    /// </remarks>
    event EventHandler<PublishConfirmEventArgs>? PublishConfirmed;
}