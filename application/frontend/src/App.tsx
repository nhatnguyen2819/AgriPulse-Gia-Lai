import React, { lazy, Suspense } from 'react'
import { BrowserRouter, Routes, Route, Navigate, Link } from 'react-router-dom'
import { Layout } from './components/Layout'
import { AuthProvider, ProtectedRoute } from './auth'

const DashboardPage = lazy(() => import('./pages/DashboardPage'))
const MapPage = lazy(() => import('./pages/MapWorkspacePage').then(module => ({ default: module.MapWorkspacePage })))
const AccountPage = lazy(() => import('./pages/AccountPage'))

function PendingPage({ title }: { title: string }) {
  return <section className="panel page-stack"><span className="badge">Chưa triển khai giao diện nghiệp vụ</span><h1>{title}</h1><p>Tổng quan, xác thực và bản đồ GIS/DSS đã được tích hợp. Màn hình này đã có vị trí điều hướng để tích hợp API trong giai đoạn tiếp theo.</p><p>Không có kết quả hoặc dữ liệu mẫu được hiển thị.</p><Link className="text-link" to="/">Về tổng quan</Link></section>
}

export default function App() {
  return (
    <BrowserRouter>
      <AuthProvider>
        <Layout>
          <Suspense fallback={<div className="panel" role="status">Đang tải màn hình…</div>}>
            <Routes>
              <Route path="/" element={<DashboardPage />} />
              <Route path="/account" element={<AccountPage />} />
              <Route path="/map" element={<MapPage />} />
              <Route path="/comparison" element={<PendingPage title="So sánh cây trồng" />} />
              <Route path="/calendar" element={<PendingPage title="Lịch & kế hoạch canh tác" />} />
              <Route path="/news" element={<PendingPage title="Tin tức" />} />
              <Route path="/farm-areas" element={<ProtectedRoute><PendingPage title="Vùng canh tác" /></ProtectedRoute>} />
              <Route path="/history" element={<ProtectedRoute><PendingPage title="Lịch sử phân tích" /></ProtectedRoute>} />
              <Route path="/admin" element={<ProtectedRoute admin><PendingPage title="Quản trị" /></ProtectedRoute>} />
              <Route path="/calendar-climate" element={<Navigate to="/calendar" replace />} />
              <Route path="/decision" element={<Navigate to="/map" replace />} />
              <Route path="/climate" element={<Navigate to="/calendar" replace />} />
              <Route path="/bigdata" element={<PendingPage title="Phân tích dữ liệu — chưa tích hợp giao diện sáu cây" />} />
              <Route path="/analytics" element={<Navigate to="/bigdata" replace />} />
              <Route path="/data-center" element={<Navigate to="/bigdata" replace />} />
              <Route path="*" element={<section className="panel"><h1>Không tìm thấy trang</h1><Link to="/">Về tổng quan</Link></section>} />
            </Routes>
          </Suspense>
        </Layout>
      </AuthProvider>
    </BrowserRouter>
  )
}
