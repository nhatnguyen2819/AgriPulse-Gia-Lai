// UX guidance only, not a surveying or hardware-accuracy certification.
export const locationPolicy = {
  gps: { enableHighAccuracy: true, timeout: 20000, maximumAge: 0 },
  accuracyBands: [
    { max: 10, label: 'Rất tốt' },
    { max: 30, label: 'Tốt' },
    { max: 100, label: 'Trung bình' },
    { max: 500, label: 'Thấp' },
    { max: Infinity, label: 'Rất thấp' },
  ],
  maxFixAgeMs: 60000,
  maxFutureSkewMs: 5000,
  reviewAboveMeters: 100,
  maxCircleCheckMeters: 5000,
  circleSteps: 64,
}

export function accuracyQuality(value: unknown) {
  if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0)
    return { valid: false, label: 'Không xác định — sai số không hợp lệ', review: true }
  return {
    valid: true,
    label: locationPolicy.accuracyBands.find(band => value <= band.max)!.label,
    review: value > locationPolicy.reviewAboveMeters,
  }
}

export function gpsFixIsFresh(timestamp: unknown, now = Date.now()) {
  return typeof timestamp === 'number' && Number.isFinite(timestamp) && timestamp > 0
    && now - timestamp <= locationPolicy.maxFixAgeMs && timestamp - now <= locationPolicy.maxFutureSkewMs
}
