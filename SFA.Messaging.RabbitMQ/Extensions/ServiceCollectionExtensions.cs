using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using SFA.Messaging.RabbitMQ.Configuration;
using SFA.Messaging.RabbitMQ.Core.Interfaces;
using SFA.Messaging.RabbitMQ.HealthChecks;
using SFA.Messaging.RabbitMQ.Implementations;
using SFA.Messaging.RabbitMQ.Implementations.Connections;

namespace SFA.Messaging.RabbitMQ.Extensions;

/// <summary>
/// IServiceCollection에 엔터프라이즈 메시징 서비스를 등록하기 위한 확장 메서드 모음
/// </summary>
/// <remarks>
/// 이 클래스는 의존성 주입 컨테이너에 메시징 관련 서비스들을 편리하게 등록할 수 있는 메서드를 제공합니다.
/// </remarks>
public static class ServiceCollectionExtensions
{
    /// <summary>
    /// 엔터프라이즈 메시징 서비스들을 의존성 주입 컨테이너에 등록합니다.
    /// </summary>
    /// <param name="services">서비스 컬렉션</param>
    /// <param name="configureOptions">메시징 옵션 구성 델리게이트</param>
    /// <returns>체이닝을 위한 IServiceCollection</returns>
    /// <exception cref="ArgumentNullException">services 또는 configureOptions가 null인 경우</exception>
    /// <remarks>
    /// 다음 서비스들이 등록됩니다:
    /// - IConnectionManager (Singleton)
    /// - IMessagingClient (Scoped)
    /// - RabbitMQ HealthCheck
    /// </remarks>
    /// <example>
    /// <code>
    /// services.AddEnterpriseMessaging(options =>
    /// {
    ///     options.ConnectionString = "amqp://localhost";
    ///     options.MaxConnections = 10;
    /// });
    /// </code>
    /// </example>
    public static IServiceCollection AddEnterpriseMessaging(
        this IServiceCollection services,
        Action<MessagingOptions> configureOptions)
    {
        // 매개변수 유효성 검사
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configureOptions);

        // MessagingOptions 구성 등록
        services.Configure(configureOptions);

        // 핵심 서비스 등록
        // - IConnectionManager: Singleton으로 등록하여 연결 풀을 전체 애플리케이션에서 공유
        services.TryAddSingleton<IConnectionManager, ConnectionManager>();

        // 클라이언트 등록
        // - IMessagingClient: Scoped로 등록하여 요청별로 독립적인 인스턴스 제공
        services.TryAddScoped<IMessagingClient, EnterpriseMessagingClient>();

        // RabbitMQ 헬스체크 등록
        services.AddHealthChecks()
            .AddCheck<RabbitMQHealthCheck>("rabbitmq");

        return services;
    }

    /// <summary>
    /// 메시징 백그라운드 서비스를 의존성 주입 컨테이너에 등록합니다.
    /// </summary>
    /// <typeparam name="T">등록할 백그라운드 서비스 타입</typeparam>
    /// <param name="services">서비스 컬렉션</param>
    /// <returns>체이닝을 위한 IServiceCollection</returns>
    /// <exception cref="ArgumentNullException">services가 null인 경우</exception>
    /// <remarks>
    /// 이 메서드는 메시징 시스템을 사용하는 백그라운드 서비스를 등록할 때 사용됩니다.
    /// 백그라운드 서비스는 애플리케이션 시작시 자동으로 시작되고 종료시 중지됩니다.
    /// </remarks>
    /// <example>
    /// <code>
    /// services.AddMessagingHostedService&lt;MessageProcessorService&gt;();
    /// </code>
    /// </example>
    public static IServiceCollection AddMessagingHostedService<T>(
        this IServiceCollection services)
        where T : class, IHostedService
    {
        ArgumentNullException.ThrowIfNull(services);

        // 백그라운드 서비스 등록
        services.AddHostedService<T>();

        return services;
    }

    /// <summary>
    /// 메시징 관련 로깅 구성을 추가합니다. (확장성을 위한 예약 메서드)
    /// </summary>
    /// <param name="services">서비스 컬렉션</param>
    /// <param name="configureLogging">로깅 구성 델리게이트</param>
    /// <returns>체이닝을 위한 IServiceCollection</returns>
    /// <exception cref="ArgumentNullException">services가 null인 경우</exception>
    /// <remarks>
    /// 현재는 기본 구현이지만, 향후 메시징 전용 로깅 설정이 필요한 경우 확장할 수 있습니다.
    /// </remarks>
    public static IServiceCollection AddMessagingLogging(
        this IServiceCollection services,
        Action<IServiceCollection>? configureLogging = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        // 향후 메시징 전용 로깅 구성 추가 가능
        configureLogging?.Invoke(services);

        return services;
    }
}