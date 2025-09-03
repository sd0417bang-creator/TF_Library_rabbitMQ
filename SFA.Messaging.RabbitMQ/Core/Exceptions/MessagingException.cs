namespace SFA.Messaging.RabbitMQ.Core.Exceptions;

/// <summary>
/// 메시징 시스템 관련 기본 예외 클래스입니다.
/// </summary>
/// <remarks>
/// 모든 메시징 관련 예외의 기반 클래스로 사용됩니다.
/// 메시징 라이브러리에서 발생하는 모든 예외를 포괄적으로 처리할 때 사용할 수 있습니다.
/// </remarks>
public class MessagingException : Exception
{
    /// <summary>
    /// MessagingException 클래스의 새 인스턴스를 초기화합니다.
    /// </summary>
    public MessagingException() : base() { }

    /// <summary>
    /// 지정된 오류 메시지를 사용하여 MessagingException 클래스의 새 인스턴스를 초기화합니다.
    /// </summary>
    /// <param name="message">예외를 설명하는 오류 메시지.</param>
    public MessagingException(string message) : base(message) { }

    /// <summary>
    /// 지정된 오류 메시지와 내부 예외를 사용하여 MessagingException 클래스의 새 인스턴스를 초기화합니다.
    /// </summary>
    /// <param name="message">예외를 설명하는 오류 메시지.</param>
    /// <param name="innerException">현재 예외의 원인인 예외.</param>
    public MessagingException(string message, Exception innerException) : base(message, innerException) { }
}

/// <summary>
/// RabbitMQ 연결 관련 예외 클래스입니다.
/// </summary>
/// <remarks>
/// 연결 생성, 연결 끊김, 연결 복구 실패 등의 상황에서 발생합니다.
/// 네트워크 문제나 서버 이슈를 나타낼 수 있습니다.
/// </remarks>
public class ConnectionException : MessagingException
{
    /// <summary>
    /// ConnectionException 클래스의 새 인스턴스를 초기화합니다.
    /// </summary>
    public ConnectionException() : base() { }

    /// <summary>
    /// 지정된 오류 메시지를 사용하여 ConnectionException 클래스의 새 인스턴스를 초기화합니다.
    /// </summary>
    /// <param name="message">예외를 설명하는 오류 메시지.</param>
    public ConnectionException(string message) : base(message) { }

    /// <summary>
    /// 지정된 오류 메시지와 내부 예외를 사용하여 ConnectionException 클래스의 새 인스턴스를 초기화합니다.
    /// </summary>
    /// <param name="message">예외를 설명하는 오류 메시지.</param>
    /// <param name="innerException">현재 예외의 원인인 예외.</param>
    public ConnectionException(string message, Exception innerException) : base(message, innerException) { }
}

/// <summary>
/// 메시지 발행 관련 예외 클래스입니다.
/// </summary>
/// <remarks>
/// 메시지 발행 실패, Exchange 오류, 직렬화 오류 등에서 발생합니다.
/// 발행자 관련 문제를 진단하는 데 사용됩니다.
/// </remarks>
public class PublishException : MessagingException
{
    /// <summary>
    /// PublishException 클래스의 새 인스턴스를 초기화합니다.
    /// </summary>
    public PublishException() : base() { }

    /// <summary>
    /// 지정된 오류 메시지를 사용하여 PublishException 클래스의 새 인스턴스를 초기화합니다.
    /// </summary>
    /// <param name="message">예외를 설명하는 오류 메시지.</param>
    public PublishException(string message) : base(message) { }

    /// <summary>
    /// 지정된 오류 메시지와 내부 예외를 사용하여 PublishException 클래스의 새 인스턴스를 초기화합니다.
    /// </summary>
    /// <param name="message">예외를 설명하는 오류 메시지.</param>
    /// <param name="innerException">현재 예외의 원인인 예외.</param>
    public PublishException(string message, Exception innerException) : base(message, innerException) { }
}

/// <summary>
/// 메시지 소비 관련 예외 클래스입니다.
/// </summary>
/// <remarks>
/// 메시지 수신 실패, 역직렬화 오류, 소비자 설정 오류 등에서 발생합니다.
/// 소비자 관련 문제를 진단하는 데 사용됩니다.
/// </remarks>
public class ConsumeException : MessagingException
{
    /// <summary>
    /// ConsumeException 클래스의 새 인스턴스를 초기화합니다.
    /// </summary>
    public ConsumeException() : base() { }

    /// <summary>
    /// 지정된 오류 메시지를 사용하여 ConsumeException 클래스의 새 인스턴스를 초기화합니다.
    /// </summary>
    /// <param name="message">예외를 설명하는 오류 메시지.</param>
    public ConsumeException(string message) : base(message) { }

    /// <summary>
    /// 지정된 오류 메시지와 내부 예외를 사용하여 ConsumeException 클래스의 새 인스턴스를 초기화합니다.
    /// </summary>
    /// <param name="message">예외를 설명하는 오류 메시지.</param>
    /// <param name="innerException">현재 예외의 원인인 예외.</param>
    public ConsumeException(string message, Exception innerException) : base(message, innerException) { }
}
