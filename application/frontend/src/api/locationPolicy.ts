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

let devicePosition: {lat:number;lon:number;accuracy:number;timestamp:number}|null=null
let deviceGeneration=0
let pendingDevicePosition:Promise<GeolocationPosition>|null=null
export const getDevicePosition=()=>devicePosition
export const clearDevicePosition=()=>{deviceGeneration++;devicePosition=null;pendingDevicePosition=null}
export function requestDevicePosition(): Promise<GeolocationPosition> {
  if(pendingDevicePosition)return pendingDevicePosition
  const generation=deviceGeneration
  const promise=new Promise<GeolocationPosition>((resolve, reject) => {
    if (!window.isSecureContext || !navigator.geolocation) {
      reject(new Error('Thiết bị chưa hỗ trợ định vị tại đây. Hãy chọn trên bản đồ hoặc nhập tọa độ.'))
      return
    }
    navigator.geolocation.getCurrentPosition(position=>{
      if(generation!==deviceGeneration){reject(new DOMException('Aborted','AbortError'));return}
      const {latitude:lat,longitude:lon,accuracy}=position.coords
      if(!Number.isFinite(lat)||!Number.isFinite(lon)||Math.abs(lat)>90||Math.abs(lon)>180||!accuracyQuality(accuracy).valid||!gpsFixIsFresh(position.timestamp)){
        reject(new Error('Vị trí chưa hợp lệ. Hãy định vị lại hoặc chọn trên bản đồ.'));return
      }
      devicePosition={lat,lon,accuracy,timestamp:position.timestamp}
      resolve(position)
    }, reject, locationPolicy.gps)
  })
  pendingDevicePosition=promise
  void promise.finally(()=>{if(pendingDevicePosition===promise)pendingDevicePosition=null}).catch(()=>{})
  return promise
}

export function gpsFailureMessage(error: unknown) {
  if(error instanceof Error&&['Thiết bị chưa hỗ trợ định vị tại đây. Hãy chọn trên bản đồ hoặc nhập tọa độ.','Vị trí chưa hợp lệ. Hãy định vị lại hoặc chọn trên bản đồ.'].includes(error.message))return error.message
  const code = (error as GeolocationPositionError)?.code
  return code === 1 ? 'Bạn đã từ chối quyền vị trí. Hãy chọn trên bản đồ hoặc nhập tọa độ.'
    : code === 3 ? 'Định vị quá thời gian chờ. Hãy thử lại hoặc chọn trên bản đồ.'
    : 'Chưa xác định được vị trí. Hãy thử lại hoặc chọn trên bản đồ.'
}
