using System.ComponentModel.DataAnnotations;

namespace SFA.Messaging.RabbitMQ.Configuration;

/// <summary>
/// 메시징 시스템의 전역 구성 옵션을 담는 클래스입니다.
/// </summary>
/// <remarks>
/// appsettings.json의 "Messaging" 섹션에서 바인딩되는 설정들입니다.
/// 데이터 어노테이션을 사용한 유효성 검사를 지원합니다.
/// </remarks>
public class MessagingOptions
{
    /// <summary>
    /// 구성 섹션 이름입니다.
    /// </summary>
    public const string SectionName = "Messaging";

    /// <summary>
    /// RabbitMQ 서버 연결 문자열입니다.
    /// </summary>
    /// <value>AMQP 프로토콜 URL. 예: "amqp://guest:guest@localhost:5672/"</value>
    /// <remarks>
    /// 사용자명, 비밀번호, 호스트, 포트, 가상 호스트 정보를 포함합니다.
    /// 보안을 위해 환경변수나 시크릿 관리자를 사용하는 것이 권장됩니다.
    /// </remarks>
    [Required(ErrorMessage = "연결 문자열은 필수입니다")]
    [Url(ErrorMessage = "올바른 AMQP URL 형식이 아닙니다")]
    public required string ConnectionString { get; set; }

    /// <summary>
    /// 연결 풀의 최대 연결 수입니다.
    /// </summary>
    /// <value>최대 연결 수. 기본값은 10개입니다.</value>
    /// <remarks>
    /// 동시 연결 수를 제한하여 서버 리소스를 보호합니다.
    /// 애플리케이션의 동시성 요구사항에 맞게 조정해야 합니다.
    /// </remarks>
    [Range(1, 100, ErrorMessage = "최대 연결 수는 1-100 범위여야 합니다")]
    public int MaxConnections { get; set; } = 10;

    /// <summary>
    /// 전역 프리페치 카운트입니다.
    /// </summary>
    /// <value>프리페치 카운트. 기본값은 50개입니다.</value>
    /// <remarks>
    /// 소비자가 한 번에 가져올 수 있는 미확인 메시지 수를 제한합니다.
    /// 개별 소비자 옵션에서 재정의할 수 있습니다.
    /// </remarks>
    [Range(1, 1000, ErrorMessage = "프리페치 카운트는 1-1000 범위여야 합니다")]
    public ushort PrefetchCount { get; set; } = 50;

    /// <summary>
    /// Dead Letter Queue 기능의 전역 활성화 여부입니다.
    /// </summary>
    /// <value>DLQ 활성화 여부. 기본값은 true입니다.</value>
    /// <remarks>
    /// 개별 소비자 옵션에서 재정의할 수 있습니다.
    /// 메시지 추적과 오류 분석을 위해 활성화하는 것이 권장됩니다.
    /// </remarks>
    public bool EnableDeadLetterQueue { get; set; } = true;

    /// <summary>
    /// 재시도 정책 설정입니다.
    /// </summary>
    /// <value>재시도 정책 옵션 객체.</value>
    /// <remarks>
    /// 메시지 처리 실패 시의 재시도 동작을 제어합니다.
    /// </remarks>
    public RetryPolicyOptions RetryPolicy { get; set; } = new();

    /// <summary>
    /// Dead Letter Queue 관련 설정입니다.
    /// </summary>
    /// <value>DLQ 설정 옵션 객체.</value>
    /// <remarks>
    /// DLQ의 이름과 독성 메시지 탐지 등을 구성합니다.
    /// </remarks>
    public DeadLetterOptions DeadLetter { get; set; } = new();

    /// <summary>
    /// 연결 관련 설정입니다.
    /// </summary>
    /// <value>연결 옵션 객체.</value>
    /// <remarks>
    /// 하트비트, 자동 복구 등의 연결 동작을 제어합니다.
    /// </remarks>
    public ConnectionOptions Connection { get; set; } = new();
}

/// <summary>
/// 재시도 정책 관련 옵션을 담는 클래스입니다.
/// </summary>
/// <remarks>
/// 메시지 처리 실패 시의 재시도 동작을 세밀하게 제어할 수 있습니다.
/// 지수적 백오프(Exponential Backoff) 알고리즘을 지원합니다.
/// </remarks>
public class RetryPolicyOptions
{
    /// <summary>
    /// 최대 재시도 횟수입니다.
    /// </summary>
    /// <value>최대 재시도 횟수. 기본값은 3회입니다.</value>
    /// <remarks>
    /// 0으로 설정하면 재시도하지 않습니다.
    /// 너무 높게 설정하면 시스템 리소스를 과도하게 사용할 수 있습니다.
    /// </remarks>
    [Range(0, 10, ErrorMessage = "최대 재시도 횟수는 0-10 범위여야 합니다")]
    public int MaxAttempts { get; set; } = 3;

    /// <summary>
    /// 초기 재시도 지연시간입니다.
    /// </summary>
    /// <value>첫 번째 재시도 시의 지연시간. 기본값은 1초입니다.</value>
    /// <remarks>
    /// 후속 재시도에서는 백오프 배수가 적용됩니다.
    /// </remarks>
    public TimeSpan InitialDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// 백오프 배수입니다.
    /// </summary>
    /// <value>재시도 시마다 지연시간에 곱해지는 배수. 기본값은 2.0입니다.</value>
    /// <remarks>
    /// 1.0이면 고정 지연, 2.0이면 지수적 증가입니다.
    /// 일시적 오류가 해결될 시간을 점진적으로 늘려줍니다.
    /// </remarks>
    [Range(1.0, 10.0, ErrorMessage = "백오프 배수는 1.0-10.0 범위여야 합니다")]
    public double BackoffMultiplier { get; set; } = 2.0;

    /// <summary>
    /// 최대 재시도 지연시간입니다.
    /// </summary>
    /// <value>재시도 지연시간의 상한값. 기본값은 5분입니다.</value>
    /// <remarks>
    /// 백오프로 인한 지연시간이 과도하게 증가하는 것을 방지합니다.
    /// </remarks>
    public TimeSpan MaxDelay { get; set; } = TimeSpan.FromMinutes(5);
}

/// <summary>
/// Dead Letter Queue 관련 옵션을 담는 클래스입니다.
/// </summary>
/// <remarks>
/// 처리 실패한 메시지들을 별도의 큐로 이동시켜 
/// 나중에 분석하거나 재처리할 수 있도록 합니다.
/// </remarks>
public class DeadLetterOptions
{
    /// <summary>
    /// Dead Letter Exchange 이름입니다.
    /// </summary>
    /// <value>DLX 이름. 기본값은 "dlx"입니다.</value>
    /// <remarks>
    /// 처리 실패한 메시지들이 전송될 Exchange입니다.
    /// 소문자, 숫자, 하이픈, 언더스코어만 사용 가능합니다.
    /// </remarks>
    [RegularExpression(@"^[a-z0-9-_]+$", ErrorMessage = "Exchange 이름은 소문자, 숫자, 하이픈, 언더스코어만 허용됩니다")]
    public string ExchangeName { get; set; } = "dlx";

    /// <summary>
    /// Dead Letter Queue 이름입니다.
    /// </summary>
    /// <value>DLQ 이름. 기본값은 "dead-letters"입니다.</value>
    /// <remarks>
    /// 처리 실패한 메시지들이 저장될 큐입니다.
    /// 소문자, 숫자, 하이픈, 언더스코어만 사용 가능합니다.
    /// </remarks>
    [RegularExpression(@"^[a-z0-9-_]+$", ErrorMessage = "Queue 이름은 소문자, 숫자, 하이픈, 언더스코어만 허용됩니다")]
    public string QueueName { get; set; } = "dead-letters";

    /// <summary>
    /// Dead Letter 라우팅 키입니다.
    /// </summary>
    /// <value>DLQ 라우팅 키. 기본값은 "failed"입니다.</value>
    /// <remarks>
    /// 실패한 메시지를 DLX로 전송할 때 사용되는 라우팅 키입니다.
    /// </remarks>
    public string RoutingKey { get; set; } = "failed";

    /// <summary>
    /// 독성 메시지(Poison Message) 탐지 기능 활성화 여부입니다.
    /// </summary>
    /// <value>독성 메시지 탐지 활성화 여부. 기본값은 true입니다.</value>
    /// <remarks>
    /// 계속해서 처리 실패를 일으키는 메시지를 자동으로 탐지하고 격리합니다.
    /// 시스템의 안정성을 보장하는 데 도움이 됩니다.
    /// </remarks>
    public bool EnablePoisonMessageDetection { get; set; } = true;
}

/// <summary>
/// RabbitMQ 연결 관련 옵션을 담는 클래스입니다.
/// </summary>
/// <remarks>
/// 연결의 안정성과 복구 동작을 제어하는 설정들입니다.
/// 네트워크 불안정 환경에서 특히 중요합니다.
/// </remarks>
public class ConnectionOptions
{
    /// <summary>
    /// 하트비트 간격입니다.
    /// </summary>
    /// <value>하트비트 전송 간격. 기본값은 60초입니다.</value>
    /// <remarks>
    /// 연결이 살아있는지 확인하기 위해 주기적으로 전송되는 신호입니다.
    /// 너무 짧으면 네트워크 트래픽이 증가하고, 너무 길면 연결 실패 탐지가 지연됩니다.
    /// </remarks>
    public TimeSpan HeartbeatInterval { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>
    /// 네트워크 복구 시도 간격입니다.
    /// </summary>
    /// <value>연결 복구 재시도 간격. 기본값은 10초입니다.</value>
    /// <remarks>
    /// 연결이 끊어진 후 재연결을 시도하는 간격입니다.
    /// 너무 짧으면 불필요한 부하를 주고, 너무 길면 복구가 지연됩니다.
    /// </remarks>
    public TimeSpan NetworkRecoveryInterval { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// 자동 복구 기능 활성화 여부입니다.
    /// </summary>
    /// <value>자동 복구 활성화 여부. 기본값은 true입니다.</value>
    /// <remarks>
    /// 연결이 끊어진 경우 자동으로 재연결을 시도합니다.
    /// 네트워크 문제나 서버 재시작 시 애플리케이션의 복원력을 높입니다.
    /// </remarks>
    public bool AutomaticRecoveryEnabled { get; set; } = true;

    /// <summary>
    /// 클라이언트에서 제공하는 연결 이름입니다.
    /// </summary>
    /// <value>연결 식별을 위한 이름. null인 경우 자동 생성됩니다.</value>
    /// <remarks>
    /// RabbitMQ 관리 인터페이스에서 연결을 식별하는 데 도움이 됩니다.
    /// 애플리케이션 이름이나 버전 정보를 포함하는 것이 좋습니다.
    /// </remarks>
    public string? ClientProvidedName { get; set; }
}