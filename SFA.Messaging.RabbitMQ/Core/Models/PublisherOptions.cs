using System.Text.Json;

namespace SFA.Messaging.RabbitMQ.Core.Models;

/// <summary>
/// 발행자(Publisher) 생성 및 구성을 위한 옵션 클래스입니다.
/// </summary>
/// <remarks>
/// 발행자의 Exchange 설정, 직렬화 옵션, 확인 설정 등을 구성할 수 있습니다.
/// 설정되지 않은 항목들은 기본값이나 전역 설정을 사용합니다.
/// </remarks>
public class PublisherOptions
{
    /// <summary>
    /// 기본적으로 사용할 Exchange 이름입니다.
    /// </summary>
    /// <value>기본 Exchange 이름. null인 경우 각 발행 시 개별 지정이 필요합니다.</value>
    /// <remarks>
    /// PublishContext에서 ExchangeName을 지정하지 않은 경우 이 값이 사용됩니다.
    /// 빈 문자열("")인 경우 RabbitMQ 기본 Exchange를 의미합니다.
    /// </remarks>
    public string? DefaultExchange { get; set; }

    /// <summary>
    /// Exchange의 타입입니다.
    /// </summary>
    /// <value>Exchange 타입. 기본값은 Direct입니다.</value>
    /// <remarks>
    /// 새로운 Exchange를 생성할 때 사용됩니다.
    /// 기존 Exchange와 타입이 다르면 채널 예외가 발생할 수 있습니다.
    /// </remarks>
    public ExchangeType ExchangeType { get; set; } = ExchangeType.Direct;

    /// <summary>
    /// Exchange의 지속성 여부입니다.
    /// </summary>
    /// <value>true인 경우 서버 재시작 후에도 Exchange가 유지됩니다. 기본값은 true입니다.</value>
    /// <remarks>
    /// 프로덕션 환경에서는 일반적으로 true로 설정합니다.
    /// false로 설정하면 임시 Exchange가 생성됩니다.
    /// </remarks>
    public bool Durable { get; set; } = true;

    /// <summary>
    /// 자동 삭제 여부입니다.
    /// </summary>
    /// <value>true인 경우 마지막 큐가 언바인딩되면 Exchange가 자동 삭제됩니다. 기본값은 false입니다.</value>
    /// <remarks>
    /// 임시 Exchange나 테스트 목적으로 사용할 때 true로 설정할 수 있습니다.
    /// 프로덕션에서는 일반적으로 false로 유지합니다.
    /// </remarks>
    public bool AutoDelete { get; set; } = false;

    /// <summary>
    /// 발행 확인(Publisher Confirms) 기능 사용 여부입니다.
    /// </summary>
    /// <value>true인 경우 발행 확인을 사용합니다. 기본값은 true입니다.</value>
    /// <remarks>
    /// 메시지 전송의 신뢰성을 보장하지만 성능에 영향을 줄 수 있습니다.
    /// 고성능이 필요한 경우 false로 설정할 수 있습니다.
    /// </remarks>
    public bool ConfirmSelect { get; set; } = true;

    /// <summary>
    /// JSON 직렬화에 사용할 옵션입니다.
    /// </summary>
    /// <value>JSON 직렬화 설정. 기본값은 CamelCase 정책을 사용합니다.</value>
    /// <remarks>
    /// 메시지 객체를 JSON으로 변환할 때 사용됩니다.
    /// 다른 시스템과의 호환성을 위해 네이밍 정책이나 기타 설정을 조정할 수 있습니다.
    /// </remarks>
    public JsonSerializerOptions JsonSerializerOptions { get; set; } = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase
    };
}