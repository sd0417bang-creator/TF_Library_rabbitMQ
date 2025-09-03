namespace SFA.Messaging.RabbitMQ.Core.Models;

/// <summary>
/// 소비자(Consumer) 생성 및 구성을 위한 옵션 클래스입니다.
/// </summary>
/// <remarks>
/// 큐 설정, 프리페치 설정, 재시도 정책, Dead Letter Queue 설정 등을 포함합니다.
/// 소비자의 동작을 세밀하게 제어할 수 있습니다.
/// </remarks>
public class ConsumerOptions
{
    /// <summary>
    /// 소비할 큐의 이름입니다.
    /// </summary>
    /// <value>큐 이름. null인 경우 자동으로 생성된 큐 이름을 사용합니다.</value>
    /// <remarks>
    /// null인 경우 RabbitMQ가 임시 큐를 생성합니다.
    /// 영구적인 큐를 사용하려면 명시적으로 이름을 지정해야 합니다.
    /// </remarks>
    public string? QueueName { get; set; }

    /// <summary>
    /// 바인딩할 Exchange 이름입니다.
    /// </summary>
    /// <value>Exchange 이름. null인 경우 기본 Exchange를 사용합니다.</value>
    /// <remarks>
    /// 큐를 특정 Exchange에 바인딩하여 메시지를 수신합니다.
    /// </remarks>
    public string? ExchangeName { get; set; }

    /// <summary>
    /// Exchange의 타입입니다.
    /// </summary>
    /// <value>Exchange 타입. 기본값은 Direct입니다.</value>
    /// <remarks>
    /// Exchange가 존재하지 않을 때 생성하는 경우에만 사용됩니다.
    /// </remarks>
    public ExchangeType ExchangeType { get; set; } = ExchangeType.Direct;

    /// <summary>
    /// 큐에 바인딩할 라우팅 키 목록입니다.
    /// </summary>
    /// <value>라우팅 키 배열. 기본값은 빈 배열입니다.</value>
    /// <remarks>
    /// 여러 라우팅 키에 대해 동시에 메시지를 수신할 수 있습니다.
    /// Topic Exchange의 경우 와일드카드 패턴을 사용할 수 있습니다.
    /// </remarks>
    public string[] RoutingKeys { get; set; } = Array.Empty<string>();

    /// <summary>
    /// 프리페치 카운트입니다.
    /// </summary>
    /// <value>한 번에 가져올 수 있는 미확인 메시지 수. 기본값은 50입니다.</value>
    /// <remarks>
    /// 높은 값은 처리량을 증가시키지만 메모리 사용량도 증가시킵니다.
    /// 메시지 처리 시간이 긴 경우 낮은 값을 사용하는 것이 좋습니다.
    /// </remarks>
    public ushort PrefetchCount { get; set; } = 50;

    /// <summary>
    /// 자동 확인(Auto ACK) 모드 사용 여부입니다.
    /// </summary>
    /// <value>true인 경우 메시지 수신 시 자동으로 ACK 처리됩니다. 기본값은 false입니다.</value>
    /// <remarks>
    /// false인 경우 메시지 처리 결과에 따라 ACK/NACK이 결정됩니다.
    /// true로 설정하면 메시지 처리 실패 시에도 메시지가 손실될 수 있습니다.
    /// </remarks>
    public bool AutoAck { get; set; } = false;

    /// <summary>
    /// 큐의 지속성 여부입니다.
    /// </summary>
    /// <value>true인 경우 서버 재시작 후에도 큐가 유지됩니다. 기본값은 true입니다.</value>
    /// <remarks>
    /// 프로덕션 환경에서는 일반적으로 true로 설정합니다.
    /// </remarks>
    public bool Durable { get; set; } = true;

    /// <summary>
    /// 배타적 큐 여부입니다.
    /// </summary>
    /// <value>true인 경우 현재 연결에서만 사용 가능한 큐가 됩니다. 기본값은 false입니다.</value>
    /// <remarks>
    /// true로 설정하면 다른 연결에서 이 큐에 접근할 수 없습니다.
    /// 연결이 종료되면 큐도 자동으로 삭제됩니다.
    /// </remarks>
    public bool Exclusive { get; set; } = false;

    /// <summary>
    /// 자동 삭제 여부입니다.
    /// </summary>
    /// <value>true인 경우 마지막 소비자가 연결을 끊으면 큐가 자동 삭제됩니다. 기본값은 false입니다.</value>
    /// <remarks>
    /// 임시 큐나 테스트 목적으로 사용할 때 true로 설정할 수 있습니다.
    /// </remarks>
    public bool AutoDelete { get; set; } = false;

    /// <summary>
    /// Dead Letter Queue 기능 활성화 여부입니다.
    /// </summary>
    /// <value>true인 경우 처리 실패한 메시지가 DLQ로 이동됩니다. 기본값은 true입니다.</value>
    /// <remarks>
    /// 메시지 재처리나 오류 분석을 위해 활성화하는 것이 권장됩니다.
    /// </remarks>
    public bool EnableDeadLetterQueue { get; set; } = true;

    /// <summary>
    /// 최대 재시도 횟수입니다.
    /// </summary>
    /// <value>메시지 처리 실패 시 재시도할 최대 횟수. 기본값은 3회입니다.</value>
    /// <remarks>
    /// 이 횟수를 초과하면 메시지는 DLQ로 이동되거나 폐기됩니다.
    /// 0으로 설정하면 재시도하지 않습니다.
    /// </remarks>
    public int MaxRetryAttempts { get; set; } = 3;

    /// <summary>
    /// 재시도 간 지연시간입니다.
    /// </summary>
    /// <value>재시도 시도 사이의 대기 시간. 기본값은 5초입니다.</value>
    /// <remarks>
    /// 일시적 오류가 해결될 시간을 제공합니다.
    /// 너무 짧으면 시스템에 부하를 주고, 너무 길면 복구가 지연될 수 있습니다.
    /// </remarks>
    public TimeSpan RetryDelay { get; set; } = TimeSpan.FromSeconds(5);
}