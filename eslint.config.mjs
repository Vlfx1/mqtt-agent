// 批13 R-6：webui 前端 JS 静态扫描（flat config，eslint ≥9 形态）。
//
// 口径（spec §六 V-6-1 / req R-6）：
//   · 扫描域 = code/webui/js（16 文件：js/*.js 6 + js/pages/*.js 10）；
//     tests/probes/ 为夹具不入域。
//   · 两类发现分栏永不混装：
//       ① no-undef（断链）—— 批13 R-7 已修复，本栏期望 0；
//       ② no-unused-vars（死代码）—— 只扫不修，登记转批14。
//   · rc 记录不作门禁（禁止为 rc0 关规则）；npm run lint 的 rc 仅供参考，
//     验收以「复跑命令可执行 + 两栏计数 + 报告落盘」为准。
//
// 规则集刻意最小：只开能区分上述两栏的必要规则 + 几条零误报的结构规则。
// 不引入 stylistic / 格式化规则（本批不做代码风格统一）。
import globals from 'globals';

export default [
  {
    files: ['**/*.js'],
    languageOptions: {
      ecmaVersion: 2022,
      sourceType: 'module',
      globals: { ...globals.browser },
    },
    rules: {
      // 断链栏：未声明标识符（批13 R-7 的 P0 缺陷类别）
      'no-undef': 'error',
      // 死代码栏：未使用变量。args:'none' —— 回调形参未用是常态，
      // 计入会把信号淹没在噪声里；varsIgnorePattern '^_' 放行显式占位。
      'no-unused-vars': ['error', { args: 'none', varsIgnorePattern: '^_' }],
      // 结构规则：零误报，顺带兜住真缺陷
      'no-unreachable': 'error',
      'no-dupe-keys': 'error',
      'no-dupe-args': 'error',
    },
  },
];
