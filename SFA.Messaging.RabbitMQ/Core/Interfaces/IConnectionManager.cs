using RabbitMQ.Client;
using SFA.Messaging.RabbitMQ.Core.Exceptions;

namespace SFA.Messaging.RabbitMQ.Core.Interfaces;

/// <summary>
/// RabbitMQ 연결 관리자 인터페이스입니다.
/// 연결 풀링과 재사용을 담당합니다.
/// </summary>
/// <remarks>
/// 연결 풀을 관리하여 리소스 효율성을 높이고,
/// 자동 복구 기능을 통해 연결 안정성을 보장합니다.
/// 스레드 안전하게 설계되어 여러 스레드에서 동시에 사용할 수 있습니다.
/// </remarks>
public interface IConnectionManager : IDisposable
{
    /// <summary>
    /// 사용 가능한 연결을 가져옵니다.
    /// </summary>
    /// <param name="cancellationToken">작업 취소를 위한 토큰.</param>
    /// <returns>사용 가능한 IConnection 인스턴스.</returns>
    /// <exception cref="ConnectionException">연결 생성 또는 가져오기에 실패한 경우 발생합니다.</exception>
    /// <exception cref="OperationCanceledException">작업이 취소된 경우 발생합니다.</exception>
    /// <exception cref="ObjectDisposedException">연결 관리자가 이미 해제된 경우 발생합니다.</exception>
    /// <remarks>
    /// 풀에서 사용 가능한 연결이 있으면 재사용하고,
    /// 없으면 새 연결을 생성합니다.
    /// 반환된 연결은 사용 후 반드시 ReturnConnection()으로 반환해야 합니다.
    /// </remarks>
    Task<IConnection> GetConnectionAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// 사용이 완료된 연결을 풀에 반환합니다.
    /// </summary>
    /// <param name="connection">반환할 연결 객체.</param>
    /// <exception cref="ArgumentNullException">connection이 null인 경우 발생합니다.</exception>
    /// <exception cref="ObjectDisposedException">연결 관리자가 이미 해제된 경우 발생합니다.</exception>
    /// <remarks>
    /// 연결이 여전히 유효하면 풀에 반환하고,
    /// 유효하지 않으면 새 연결로 교체합니다.
    /// 이미 반환된 연결을 다시 반환해도 오류가 발생하지 않습니다.
    /// </remarks>
    void ReturnConnection(IConnection connection);
}