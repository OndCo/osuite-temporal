export const header = 'osuite-temporal-v1'
export const poll = 'osuiteWaitForApproval'

export interface BundleConfig {
  names: string[]
  interval: number
  timeout: number
}

export interface Schedule {
  approvalId?: string
  originalRun: string
  position: number
  phase: 'start' | 'claim' | 'recover'
}
