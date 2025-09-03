using System.Diagnostics.CodeAnalysis;

namespace SFA.Messaging.RabbitMQ.Core.Models;

/// <summary>
/// 발행 확인 이벤트의 인수를 담는 클래스입니다.
/// </summary>
/// <remarks>
/// Publisher Confirms 기능을 통해 메시지 발행 결과를 알려줍니다.
/// 성공/실패 여부와 관련 오류 정보를 포함합니다.
/// </remarks>
public class PublishConfirmEventArgs : EventArgs
{
    /// <summary>
    /// 발행된 메시지의 라우팅 키입니다.
    /// </summary>
    /// <value>메시지가 발행될 때 사용된 라우팅 키.</value>
    /// <remarks>
    /// 어떤 메시지에 대한 확인인지 식별하는 데 사용됩니다.
    /// </remarks>
    public required string RoutingKey { get; init; }

    /// <summary>
    /// 발행 성공 여부입니다.
    /// </summary>
    /// <value>발행이 성공하면 true, 실패하면 false.</value>
    /// <remarks>
    /// RabbitMQ 서버로부터 받은 확인 결과입니다.
    /// </remarks>
    public required bool Success { get; init; }

    /// <summary>
    /// 발행 실패 시 발생한 예외입니다.
    /// </summary>
    /// <value>발생한 예외 객체. 성공한 경우 null입니다.</value>
    /// <remarks>
    /// 실패 원인을 분석하고 적절한 조치를 취하는 데 사용할 수 있습니다.
    /// </remarks>
    public Exception? Exception { get; init; }

    /// <summary>
    /// PublishConfirmEventArgs의 새 인스턴스를 초기화합니다.
    /// </summary>
    /// <param name="routingKey">메시지의 라우팅 키.</param>
    /// <param name="success">발행 성공 여부.</param>
    /// <param name="exception">발생한 예외 (선택사항).</param>
    /// <exception cref="ArgumentNullException">routingKey가 null인 경우 발생합니다.</exception>
    /// <exception cref="ArgumentException">routingKey가 빈 문자열인 경우 발생합니다.</exception>
    //public PublishConfirmEventArgs(string routingKey, bool success, Exception? exception = null)
    //{
    //    RoutingKey = routingKey ?? throw new ArgumentNullException(nameof(routingKey));
    //    if (string.IsNullOrEmpty(routingKey))
    //        throw new ArgumentException("라우팅 키는 빈 문자열일 수 없습니다.", nameof(routingKey));

    //    Success = success;
    //    Exception = exception;
    //}
    [SetsRequiredMembers]
    public PublishConfirmEventArgs(string routingKey, bool success, Exception? exception = null)
    {
        RoutingKey = routingKey ?? throw new ArgumentNullException(nameof(routingKey));
        Success = success;
        Exception = exception;
    }
}

/// <summary>
/// 소비자 이벤트의 인수를 담는 클래스입니다.
/// </summary>
/// <remarks>
/// 메시지 수신 시 발생하는 이벤트의 정보를 담습니다.
/// 모니터링이나 로깅에 유용합니다.
/// </remarks>
public class ConsumerEventArgs : EventArgs
{
    /// <summary>
    /// 수신된 메시지의 라우팅 키입니다.
    /// </summary>
    /// <value>메시지의 라우팅 키.</value>
    /// <remarks>
    /// 메시지 분류나 통계 수집에 사용할 수 있습니다.
    /// </remarks>
    public required string RoutingKey { get; init; }

    /// <summary>
    /// 메시지의 타입 정보입니다.
    /// </summary>
    /// <value>메시지 타입을 나타내는 문자열.</value>
    /// <remarks>
    /// 일반적으로 메시지 본문의 클래스 이름이나 스키마 정보입니다.
    /// </remarks>
    public required string MessageType { get; init; }

    /// <summary>
    /// 메시지 처리가 시작된 시간입니다.
    /// </summary>
    /// <value>처리 시작 시간 (UTC). 기본값은 현재 시간입니다.</value>
    /// <remarks>
    /// 메시지 처리 시간을 측정하는 데 사용할 수 있습니다.
    /// </remarks>
    public DateTime ProcessingStarted { get; init; } = DateTime.UtcNow;
}