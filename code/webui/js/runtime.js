// runtime.js —— 共享运行时：全局 state 与页面 ctx（批28 T1 自 app.js 拆出）
//
// 拆分动因：app.js（932 行）超预算；compose 弹窗整块迁 compose.js 后，
// state 与 ctx 需在 app.js / compose.js 之间共享，独立本模块避免循环 import。
// ctx 的函数槽由 app.js 启动时 Object.assign 回填；页面模块拿到的是同一对象。
export const state = {
  namespaces: [],
  overview: null,
  health: null,
  route: { page: 'overview', ns: null, instance: null, room: null },
  federation: null,
  localInstanceId: 'local',
  federationProbed: false,
  federationProbing: false,
  federationError: null,
  page: null,
  sse: null,
  connected: false,
  lastDataAt: null,
  lastError: null,
};

export const ctx = {
  api: null,
  state,
  navigate: null,
  refreshNamespaces: null,
  refreshHealth: null,
  openCompose: null,
  setTitle: null,
  toast: null,
  onComposeSent: null,
  onComposeSending: null,
  onComposeFailed: null,
  markDataFresh() {},
};
