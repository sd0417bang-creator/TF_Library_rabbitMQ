using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using SFA.Messaging.RabbitMQ.Configuration;
using SFA.Messaging.RabbitMQ.Core.Interfaces;
using SFA.Messaging.RabbitMQ.Core.Models;
using SFA.Messaging.RabbitMQ.Implementations.Connections;
using SFA.Messaging.RabbitMQ.Implementations.Consumers;
using SFA.Messaging.RabbitMQ.Implementations.Publishers;
using SFA.Messaging.RabbitMQ.Implementations.Rpc;

namespace SFA.Messaging.RabbitMQ.Implementations;

/// <summary>
/// RabbitMQ 기반 엔터프라이즈 메시징 시스템의 메인 클라이언트
/// Publisher, Consumer, RpcClient의 생성과 관리를 담당합니다.
/// </summary>
/// <remarks>
/// 이 클래스는 메시징 시스템의 진입점 역할을 하며,
/// 연결 관리와 건강성 모니터링 기능도 제공합니다.
/// </remarks>
public class EnterpriseMessagingClient : IMessagingClient
{
    #region Fields

    /// <summary>연결 관리자 인스턴스</summary>
    private readonly IConnectionManager _connectionManager;

    /// <summary>로깅을 위한 ILogger 인스턴스</summary>
    private readonly ILogger<EnterpriseMessagingClient> _logger;

    /// <summary>로깅을 위한 ILoggerFactory 인스턴스</summary>
    private readonly ILoggerFactory _loggerFactory;

    /// <summary>메시징 구성 옵션</summary>
    private readonly MessagingOptions _options;

    /// <summary>연결 상태 모니터</summary>
    private readonly IConnectionHealth _connectionHealth;

    /// <summary>객체 해제 상태를 나타내는 플래그</summary>
    private volatile bool _disposed;

    #endregion

    #region Constructor

    /// <summary>
    /// EnterpriseMessagingClient의 새 인스턴스를 초기화합니다.
    /// </summary>
    /// <param name="connectionManager">연결 관리자</param>
    /// <param name="logger">로깅을 위한 ILogger 인스턴스</param>
    /// <param name="loggerFactory">하위 컴포넌트 로거 생성을 위한 팩토리</param> 
    /// <param name="options">메시징 구성 옵션</param>
    /// <exception cref="ArgumentNullException">매개변수 중 하나가 null인 경우</exception>
    public EnterpriseMessagingClient(
        IConnectionManager connectionManager,
        ILogger<EnterpriseMessagingClient> logger,
        ILoggerFactory loggerFactory,
        IOptions<MessagingOptions> options)
    {
        _connectionManager = connectionManager ?? throw new ArgumentNullException(nameof(connectionManager));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _loggerFactory = loggerFactory ?? throw new ArgumentNullException(nameof(loggerFactory));
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));

        // 연결 상태 모니터 초기화
        _connectionHealth = new ConnectionHealthMonitor(
            _connectionManager,
            //_logger.CreateLogger<ConnectionHealthMonitor>());
            _loggerFactory.CreateLogger<ConnectionHealthMonitor>());

        _logger.LogInformation("EnterpriseMessagingClient 초기화 완료");
    }

    #endregion

    #region Public Properties

    /// <summary>
    /// 연결 상태 모니터에 대한 접근을 제공합니다.
    /// </summary>
    /// <value>연결 건강성을 모니터링하는 IConnectionHealth 인스턴스</value>
    public IConnectionHealth ConnectionHealth => _connectionHealth;

    #endregion

    #region Public Methods

    /// <summary>
    /// 메시지 발행을 위한 Publisher 인스턴스를 생성합니다.
    /// </summary>
    /// <param name="options">Publisher 구성 옵션 (null인 경우 기본값 사용)</param>
    /// <returns>새로 생성된 IPublisher 인스턴스</returns>
    /// <exception cref="ObjectDisposedException">클라이언트가 이미 해제된 경우</exception>
    /// <remarks>
    /// 각 Publisher는 독립적인 채널을 사용하며, 사용 후 반드시 Dispose해야 합니다.
    /// 동시에 여러 Publisher를 사용할 수 있습니다.
    /// </remarks>
    public async Task<IPublisher> CreatePublisherAsync(PublisherOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        // 옵션이 제공되지 않은 경우 기본값 사용
        var publisherOptions = options ?? new PublisherOptions();

        // Publisher 전용 로거 생성
        //var publisherLogger = _logger.CreateLogger<DefaultPublisher>();
        var publisherLogger = _loggerFactory.CreateLogger<DefaultPublisher>();

        // Publisher 인스턴스 생성
        var publisher = new DefaultPublisher(_connectionManager, publisherLogger, publisherOptions);

        _logger.LogDebug("Publisher 생성됨: Exchange={Exchange}, ConfirmSelect={ConfirmSelect}",
            publisherOptions.DefaultExchange ?? "default", publisherOptions.ConfirmSelect);

        return await Task.FromResult(publisher);
    }

    /// <summary>
    /// 메시지 소비를 위한 Consumer 인스턴스를 생성합니다.
    /// </summary>
    /// <param name="options">Consumer 구성 옵션 (null인 경우 기본값 사용)</param>
    /// <returns>새로 생성된 IConsumer 인스턴스</returns>
    /// <exception cref="ObjectDisposedException">클라이언트가 이미 해제된 경우</exception>
    /// <remarks>
    /// 각 Consumer는 독립적인 채널을 사용하며, 사용 후 반드시 Dispose해야 합니다.
    /// Consumer는 StartAsync 호출 전까지 메시지를 소비하지 않습니다.
    /// </remarks>
    public async Task<IConsumer> CreateConsumerAsync(ConsumerOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        // 옵션이 제공되지 않은 경우 기본값 사용
        var consumerOptions = options ?? new ConsumerOptions();

        // Consumer 전용 로거 생성
        //var consumerLogger = _logger.CreateLogger<DefaultConsumer>();
        var consumerLogger = _loggerFactory.CreateLogger<DefaultConsumer>();

        // Consumer 인스턴스 생성
        var consumer = new DefaultConsumer(_connectionManager, consumerLogger, consumerOptions);

        _logger.LogDebug("Consumer 생성됨: Queue={Queue}, PrefetchCount={PrefetchCount}, AutoAck={AutoAck}",
            consumerOptions.QueueName ?? "default", consumerOptions.PrefetchCount, consumerOptions.AutoAck);

        return await Task.FromResult(consumer);
    }

    /// <summary>
    /// RPC 호출을 위한 RpcClient 인스턴스를 생성합니다.
    /// </summary>
    /// <param name="options">RPC 구성 옵션 (null인 경우 기본값 사용)</param>
    /// <returns>새로 생성된 IRpcClient 인스턴스</returns>
    /// <exception cref="ObjectDisposedException">클라이언트가 이미 해제된 경우</exception>
    /// <remarks>
    /// RpcClient는 요청-응답 패턴을 구현하며, correlation ID를 사용하여 매칭합니다.
    /// Reply queue는 자동으로 관리되며, 사용 후 반드시 Dispose해야 합니다.
    /// </remarks>
    public async Task<IRpcClient> CreateRpcClientAsync(RpcOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        // 옵션이 제공되지 않은 경우 기본값 사용
        var rpcOptions = options ?? new RpcOptions();

        // RpcClient 전용 로거 생성
        //var rpcLogger = _logger.CreateLogger<DefaultRpcClient>();
        var rpcLogger = _loggerFactory.CreateLogger<DefaultRpcClient>();

        // RpcClient 인스턴스 생성
        var rpcClient = new DefaultRpcClient(_connectionManager, rpcLogger, rpcOptions);

        _logger.LogDebug("RpcClient 생성됨: ReplyQueue={ReplyQueue}, DefaultTimeout={DefaultTimeout}",
            rpcOptions.ReplyQueueName ?? "amq.rabbitmq.reply-to", rpcOptions.DefaultTimeout);

        return await Task.FromResult(rpcClient);
    }

    #endregion

    #region IDisposable Implementation

    /// <summary>
    /// EnterpriseMessagingClient가 사용하는 모든 리소스를 해제합니다.
    /// </summary>
    /// <remarks>
    /// 연결 상태 모니터와 연결 관리자를 해제합니다.
    /// 이 메서드는 스레드 안전하며 여러 번 호출되어도 안전합니다.
    /// </remarks>
    public void Dispose()
    {
        if (_disposed) return;

        _disposed = true;

        // 연결 상태 모니터 해제
        _connectionHealth?.Dispose();

        // 연결 관리자 해제
        _connectionManager?.Dispose();

        _logger.LogInformation("EnterpriseMessagingClient 해제 완료");
    }

    #endregion
}