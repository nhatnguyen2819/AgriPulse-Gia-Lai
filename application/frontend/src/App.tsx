import React, { lazy, Suspense } from 'react'
import { BrowserRouter, Routes, Route, Navigate, Link } from 'react-router-dom'
import { Layout } from './components/Layout'
import { AuthProvider, ProtectedRoute } from './auth'

const DashboardPage = lazy(() => import('./pages/DashboardPage'))
const MapPage = lazy(() => import('./pages/MapWorkspacePage').then(module => ({ default: module.MapWorkspacePage })))
const AccountPage = lazy(() => import('./pages/AccountPage'))
const CalendarPage = lazy(() => import('./pages/CalendarPage'))
const NewsPage = lazy(() => import('./pages/NewsPage'))
const BigDataPage = lazy(() => import('./pages/BigDataOverviewPage'))
const HistoryPage = lazy(() => import('./pages/AnalysisHistoryPage'))
const FeedbackPage = lazy(() => import('./pages/FeedbackPage'))
const AdminPage = lazy(() => import('./pages/AdminOverviewPage'))
const AdminUsersPage = lazy(() => import('./pages/AdminUsersPage'))
const PrivacyPage = lazy(() => import('./pages/PrivacyPage'))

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
              <Route path="/comparison" element={<Navigate to="/map" replace />} />
              <Route path="/calendar" element={<CalendarPage />} />
              <Route path="/news" element={<NewsPage />} />
              <Route path="/farm-areas" element={<Navigate to="/account" replace />} />
              <Route path="/history" element={<ProtectedRoute><HistoryPage /></ProtectedRoute>} />
              <Route path="/plans" element={<Navigate to="/account" replace />} />
              <Route path="/feedback" element={<ProtectedRoute><FeedbackPage /></ProtectedRoute>} />
              <Route path="/admin" element={<ProtectedRoute admin><AdminPage /></ProtectedRoute>} />
              <Route path="/admin/users" element={<ProtectedRoute admin><AdminUsersPage /></ProtectedRoute>} />
              <Route path="/bigdata" element={<BigDataPage />} />
              <Route path="/privacy" element={<PrivacyPage />} />
              <Route path="/calendar-climate" element={<Navigate to="/calendar" replace />} />
              <Route path="/decision" element={<Navigate to="/map" replace />} />
              <Route path="/climate" element={<Navigate to="/calendar" replace />} />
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
