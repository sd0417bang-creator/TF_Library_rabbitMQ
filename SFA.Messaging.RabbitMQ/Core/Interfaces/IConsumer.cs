using SFA.Messaging.RabbitMQ.Core.Models;

namespace SFA.Messaging.RabbitMQ.Core.Interfaces;

/// <summary>
/// RabbitMQ 메시지 소비자 인터페이스입니다.
/// 큐에서 메시지를 수신하고 처리하는 기능을 제공합니다.
/// </summary>
/// <remarks>
/// 소비자는 백그라운드에서 지속적으로 메시지를 수신하며,
/// 메시지 처리 결과에 따라 ACK/NACK를 자동으로 처리합니다.
/// Dead Letter Queue와 재시도 메커니즘을 지원합니다.
/// </remarks>
public interface IConsumer : IDisposable, IAsyncDisposable
{
    /// <summary>
    /// 지정된 타입의 메시지 소비를 시작합니다.
    /// </summary>
    /// <typeparam name="T">소비할 메시지의 타입.</typeparam>
    /// <param name="messageHandler">메시지 처리를 담당하는 함수.</param>
    /// <param name="cancellationToken">작업 취소를 위한 토큰.</param>
    /// <returns>소비 시작 작업을 나타내는 Task.</returns>
    /// <exception cref="ArgumentNullException">messageHandler가 null인 경우 발생합니다.</exception>
    /// <exception cref="SFA.Messaging.RabbitMQ.Core.Exceptions.ConsumeException">소비 시작 중 오류가 발생한 경우 발생합니다.</exception>
    /// <exception cref="SFA.Messaging.RabbitMQ.Core.Exceptions.ConnectionException">RabbitMQ 연결에 문제가 있는 경우 발생합니다.</exception>
    /// <exception cref="OperationCanceledException">작업이 취소된 경우 발생합니다.</exception>
    /// <exception cref="ObjectDisposedException">소비자가 이미 해제된 경우 발생합니다.</exception>
    /// <exception cref="InvalidOperationException">이미 소비가 시작된 경우 발생합니다.</exception>
    /// <remarks>
    /// 메시지는 JSON에서 지정된 타입으로 역직렬화됩니다.
    /// messageHandler는 메시지 처리 결과를 ProcessingResult로 반환해야 합니다.
    /// 소비는 StopAsync()를 호출하거나 Dispose()를 호출할 때까지 지속됩니다.
    /// </remarks>
    Task StartAsync<T>(Func<MessageContext<T>, Task<ProcessingResult>> messageHandler, CancellationToken cancellationToken = default);

    /// <summary>
    /// 메시지 소비를 중지합니다.
    /// </summary>
    /// <param name="cancellationToken">작업 취소를 위한 토큰.</param>
    /// <returns>소비 중지 작업을 나타내는 Task.</returns>
    /// <exception cref="SFA.Messaging.RabbitMQ.Core.Exceptions.ConsumeException">소비 중지 중 오류가 발생한 경우 발생합니다.</exception>
    /// <exception cref="OperationCanceledException">작업이 취소된 경우 발생합니다.</exception>
    /// <exception cref="ObjectDisposedException">소비자가 이미 해제된 경우 발생합니다.</exception>
    /// <remarks>
    /// 현재 처리 중인 메시지들의 완료를 대기한 후 소비를 중지합니다.
    /// 이미 중지된 상태에서 호출해도 오류가 발생하지 않습니다.
    /// </remarks>
    Task StopAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// 메시지 수신 시 발생하는 이벤트입니다.
    /// </summary>
    /// <remarks>
    /// 이 이벤트는 메시지가 큐에서 수신될 때마다 발생하며,
    /// 메시지 처리 전에 발생합니다.
    /// 모니터링이나 로깅 목적으로 사용할 수 있습니다.
    /// </remarks>
    event EventHandler<SFA.Messaging.RabbitMQ.Core.Models.ConsumerEventArgs>? MessageReceived;
}