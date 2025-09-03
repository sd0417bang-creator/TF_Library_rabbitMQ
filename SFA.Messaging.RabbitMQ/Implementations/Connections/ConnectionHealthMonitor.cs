using Microsoft.Extensions.Logging;
using SFA.Messaging.RabbitMQ.Core.Interfaces;

namespace SFA.Messaging.RabbitMQ.Implementations.Connections;

/// <summary>
/// RabbitMQ 연결의 상태를 모니터링하는 구현체
/// 연결의 건강성을 추적하고 상태 변경 시 이벤트를 발생시킵니다.
/// </summary>
/// <remarks>
/// 이 클래스는 연결 관리자와 협력하여 전체 시스템의 건강성을 모니터링합니다.
/// </remarks>
public class ConnectionHealthMonitor : IConnectionHealth
{
    #region Fields

    /// <summary>연결 관리자 인스턴스</summary>
    private readonly IConnectionManager _connectionManager;

    /// <summary>로깅을 위한 ILogger 인스턴스</summary>
    private readonly ILogger<ConnectionHealthMonitor> _logger;

    /// <summary>현재 연결 상태 (스레드 안전)</summary>
    private volatile bool _isHealthy = true;

    /// <summary>마지막으로 발생한 오류 메시지</summary>
    private string? _lastError;

    #endregion

    #region Events

    /// <summary>
    /// 연결 상태가 변경될 때 발생하는 이벤트
    /// </summary>
    /// <remarks>
    /// bool 매개변수는 새로운 건강성 상태를 나타냅니다 (true: 정상, false: 비정상).
    /// </remarks>
    public event EventHandler<bool>? HealthChanged;

    #endregion

    #region Constructor

    /// <summary>
    /// ConnectionHealthMonitor의 새 인스턴스를 초기화합니다.
    /// </summary>
    /// <param name="connectionManager">모니터링할 연결 관리자</param>
    /// <param name="logger">로깅을 위한 ILogger 인스턴스</param>
    /// <exception cref="ArgumentNullException">connectionManager 또는 logger가 null인 경우</exception>
    public ConnectionHealthMonitor(IConnectionManager connectionManager, ILogger<ConnectionHealthMonitor> logger)
    {
        _connectionManager = connectionManager ?? throw new ArgumentNullException(nameof(connectionManager));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));

        _logger.LogDebug("ConnectionHealthMonitor 초기화됨");
    }

    #endregion

    #region Public Properties

    /// <summary>
    /// 현재 연결이 건강한 상태인지 나타냅니다.
    /// </summary>
    /// <value>연결이 정상이면 true, 그렇지 않으면 false</value>
    public bool IsHealthy => _isHealthy;

    /// <summary>
    /// 마지막으로 발생한 오류 메시지를 가져옵니다.
    /// </summary>
    /// <value>오류 메시지 문자열 또는 null</value>
    public string? LastError => _lastError;

    #endregion

    #region Private Methods

    /// <summary>
    /// 연결 상태를 설정하고 변경 시 이벤트를 발생시킵니다.
    /// </summary>
    /// <param name="healthy">새로운 건강성 상태</param>
    /// <param name="error">오류 메시지 (선택사항)</param>
    /// <remarks>
    /// 상태가 실제로 변경된 경우에만 이벤트를 발생시켜 불필요한 알림을 방지합니다.
    /// </remarks>
    private void SetHealthy(bool healthy, string? error = null)
    {
        // 상태가 실제로 변경된 경우에만 처리
        if (_isHealthy != healthy)
        {
            var previousState = _isHealthy;
            _isHealthy = healthy;
            _lastError = error;

            // 상태 변경 이벤트 발생
            try
            {
                HealthChanged?.Invoke(this, healthy);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "HealthChanged 이벤트 핸들러에서 오류 발생");
            }

            _logger.LogInformation("연결 상태 변경: {PreviousState} → {CurrentState}",
                previousState ? "Healthy" : "Unhealthy",
                healthy ? "Healthy" : "Unhealthy");

            if (!healthy && !string.IsNullOrEmpty(error))
            {
                _logger.LogWarning("연결 비정상 원인: {Error}", error);
            }
        }
    }

    #endregion

    #region IDisposable Implementation

    /// <summary>
    /// ConnectionHealthMonitor가 사용하는 리소스를 해제합니다.
    /// </summary>
    /// <remarks>
    /// 현재는 특별히 해제할 리소스가 없지만, 향후 확장성을 위해 구현되었습니다.
    /// </remarks>
    public void Dispose()
    {
        _logger.LogDebug("ConnectionHealthMonitor 해제됨");

        // 향후 정리가 필요한 리소스가 있다면 여기에 추가
        // 예: 이벤트 핸들러 정리, 타이머 중지 등
    }

    #endregion
}