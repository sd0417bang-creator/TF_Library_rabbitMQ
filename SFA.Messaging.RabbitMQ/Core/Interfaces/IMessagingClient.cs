using SFA.Messaging.RabbitMQ.Core.Exceptions;
using SFA.Messaging.RabbitMQ.Core.Models;

namespace SFA.Messaging.RabbitMQ.Core.Interfaces;

/// <summary>
/// RabbitMQ 메시징 시스템의 메인 클라이언트 인터페이스입니다.
/// 발행자, 소비자, RPC 클라이언트를 생성하고 관리하는 기능을 제공합니다.
/// </summary>
/// <remarks>
/// 이 인터페이스는 메시징 시스템의 진입점 역할을 하며,
/// 연결 관리와 각종 메시징 컴포넌트의 팩토리 역할을 수행합니다.
/// 사용 후 반드시 Dispose()를 호출하여 리소스를 정리해야 합니다.
/// </remarks>
public interface IMessagingClient : IDisposable
{
    /// <summary>
    /// 메시지 발행자를 생성합니다.
    /// </summary>
    /// <param name="options">발행자 생성 옵션. null인 경우 기본 설정을 사용합니다.</param>
    /// <returns>생성된 발행자 인스턴스를 반환하는 Task.</returns>
    /// <exception cref="ConnectionException">RabbitMQ 서버 연결에 실패한 경우 발생합니다.</exception>
    /// <exception cref="MessagingException">발행자 생성 중 오류가 발생한 경우 발생합니다.</exception>
    /// <exception cref="ObjectDisposedException">클라이언트가 이미 해제된 경우 발생합니다.</exception>
    /// <remarks>
    /// 생성된 발행자는 사용 후 반드시 Dispose()를 호출해야 합니다.
    /// 여러 개의 발행자를 생성할 수 있으며, 각각 독립적으로 관리됩니다.
    /// </remarks>
    Task<IPublisher> CreatePublisherAsync(PublisherOptions? options = null);

    /// <summary>
    /// 메시지 소비자를 생성합니다.
    /// </summary>
    /// <param name="options">소비자 생성 옵션. null인 경우 기본 설정을 사용합니다.</param>
    /// <returns>생성된 소비자 인스턴스를 반환하는 Task.</returns>
    /// <exception cref="ConnectionException">RabbitMQ 서버 연결에 실패한 경우 발생합니다.</exception>
    /// <exception cref="MessagingException">소비자 생성 중 오류가 발생한 경우 발생합니다.</exception>
    /// <exception cref="ObjectDisposedException">클라이언트가 이미 해제된 경우 발생합니다.</exception>
    /// <remarks>
    /// 생성된 소비자는 사용 후 반드시 Dispose()를 호출해야 합니다.
    /// 소비자는 백그라운드에서 메시지를 지속적으로 수신합니다.
    /// </remarks>
    Task<IConsumer> CreateConsumerAsync(ConsumerOptions? options = null);

    /// <summary>
    /// RPC(Remote Procedure Call) 클라이언트를 생성합니다.
    /// </summary>
    /// <param name="options">RPC 클라이언트 생성 옵션. null인 경우 기본 설정을 사용합니다.</param>
    /// <returns>생성된 RPC 클라이언트 인스턴스를 반환하는 Task.</returns>
    /// <exception cref="ConnectionException">RabbitMQ 서버 연결에 실패한 경우 발생합니다.</exception>
    /// <exception cref="MessagingException">RPC 클라이언트 생성 중 오류가 발생한 경우 발생합니다.</exception>
    /// <exception cref="ObjectDisposedException">클라이언트가 이미 해제된 경우 발생합니다.</exception>
    /// <remarks>
    /// RPC 클라이언트는 동기적인 요청-응답 패턴을 제공합니다.
    /// 생성된 클라이언트는 사용 후 반드시 Dispose()를 호출해야 합니다.
    /// </remarks>
    Task<IRpcClient> CreateRpcClientAsync(RpcOptions? options = null);

    /// <summary>
    /// 현재 연결 상태 정보를 제공하는 객체입니다.
    /// </summary>
    /// <value>연결 상태 모니터링을 위한 IConnectionHealth 인스턴스.</value>
    /// <remarks>
    /// 이 속성을 통해 실시간으로 연결 상태를 확인하고,
    /// 연결 상태 변경 이벤트를 구독할 수 있습니다.
    /// </remarks>
    IConnectionHealth ConnectionHealth { get; }
}