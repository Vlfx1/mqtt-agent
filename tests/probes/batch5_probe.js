/**
 * 批 5 文档批（A-9 + compose/nginx 注记）**验收探针**——node 直跑（v0.3.8）。
 *
 * 模式照本仓历史批次验收探针先例（各文件见 git 历史，批12 R-1 清理）：
 *   ① **抠源码 + 真跑**，不靠肉眼读文档；
 *   ② **断言文档里的每条路径/命令与真实实现一致**——文档批最容易出的错是
 *      「文档写的路径与代码实际用的路径不符」，所以本探针的判据是
 *      **拿文档里的断言去跑真代码**（common.py 的路径推导、probe.sh 的
 *      layout 自检、compose 的 volumes/environment、nginx 的透传头）；
 *   ③ pre/post 双档：旧版（git show HEAD:…）跑一遍断言**必须红**，
 *      新版跑一遍必须绿 ⇒ 探针对本批**敏感**（否则 = 没验）。
 *
 * 判据（对应 spec §二 批 5）：
 *   D-1  SKILL.md 增「容器内使用」一节（章节存在 + 关键要点齐全 + v2 命令形态）；
 *   D-2  文档里的 `-c` 路径写法与路径推导 canonical owner 的**真实推导**一致
 *        （批14 T4 现代化：改读被测树 code/common_config.py；
 *        identities_root = <home>/identities ⇒
 *        $MQTT_AGENT_HOME/identities/<ns>/<id>.toml）；
 *   D-3  文档**禁写死 ~/.mqtt-agent** 的告警存在，且反例代码块是错的写法；
 *   D-4  卷清单三目录与 compose/Dockerfile/entrypoint 的**实际**落点一致；
 *   D-5  compose 两根数据根都在 /data 卷内（MQTT_AGENT_HOME 与 --data）；
 *   D-6  probe.sh layout 自检：**真跑**三档（对 / 根不在卷内 / 未设置）；
 *   D-7  nginx 样例透传 X-Forwarded-Proto（6a 的 Secure cookie 前置）；
 *   D-8  SKILL 版本号 = --expect-ver（批14 T4 参数化：矩阵从树内 SKILL 抽
 *        版本传入；错版本 fixture ⇒ rc1，mutation-red 封死「判值钉死随批
 *        腐烂」——0.6.2 硬编码事故根因）；
 *   D-9  三副本 md5 一致 + bundle-check drift=0（发布门；批14 T4 起矩阵模式
 *        MQTT_AGENT_MATRIX=1 显式跳过——发布门归收口，矩阵树根无用户级副本）。
 *
 * 用法：
 *   node batch5_probe.js --expect-ver <树内SKILL版本>  # 单树跑（矩阵/CASES 形态）
 *   node batch5_probe.js                     # 仅跑 post 档（当前树；无 --expect-ver 时 D-8 红）
 *   node batch5_probe.js --pre <dir>         # 仅跑 pre 档
 *   node batch5_probe.js --pre <dir> --post <dir>   # 双档对比（推荐）
 * 退出码 0=全绿 / 1=红
 */
const fs = require('fs');
const path = require('path');
const { execFileSync } = require('child_process');

function die(msg) { console.error(`✗ ${msg}`); process.exit(1); }

function read(p) {
  if (!fs.existsSync(p)) die(`找不到文件：${p}`);
  return fs.readFileSync(p, 'utf-8');
}

// ─────────────────────────────────────── 档位运行

function runPost(root, skillPath, expectVerArg) {
  const problems = [];
  const ok = (n, d) => console.log(`✓ ${n}${d ? ' — ' + d : ''}`);
  const bad = (n, d) => { problems.push(n); console.log(`✗ ${n}${d ? ' — ' + d : ''}`); };

  const skill = read(skillPath);
  const compose = read(path.join(root, 'deploy/docker-compose.yml'));
  const dockerfile = read(path.join(root, 'deploy/Dockerfile'));
  const entrypoint = read(path.join(root, 'deploy/entrypoint.sh'));
  const probeSh = read(path.join(root, 'deploy/probe.sh'));
  const nginx = read(path.join(root, 'code/webui/nginx-sample.conf'));
  // 批14 T4 现代化（D-2）：路径推导 canonical owner = code/common_config.py
  // （批12 拆分落位，旧 code/common.py 已随 v2.0.0 退役）——直接读被测树，
  // 不再绕 bundle 副本与 MQTT_AGENT_MAIN_REPO 机器路径硬编码。
  const common = read(path.join(root, 'code/common_config.py'));

  // ── D-1 「容器内使用」一节存在 + 关键要点齐全
  const hasSection = /###\s*容器内使用/.test(skill);
  if (!hasSection) {
    bad('D-1 SKILL.md 增「容器内使用」一节', '章节不存在');
  } else {
    const points = {
      'MQTT_AGENT_HOME 提法': /MQTT_AGENT_HOME/.test(skill),
      '禁写死 ~/.mqtt-agent 的告警': /禁写死|写死.{0,6}~/.test(skill),
      '卷清单（identities 路径）': /identities\/<ns>\/<id>\.toml/.test(skill),
      '卷清单（inbox.db 路径）': /agents\/<ns>\/<id>\/inbox\.db/.test(skill),
      'machine-id 落位': /machine-id/.test(skill),
      '重建存活路径': /重建/.test(skill),
      'docker exec 样例': /docker exec/.test(skill),
      'cloud 席位实例': /cloud/.test(skill),
      'v2 命令形态（/app/agentc.py -c）': /\/app\/agentc\.py -c/.test(skill),
    };
    const missing = Object.entries(points).filter(([, v]) => !v).map(([k]) => k);
    if (missing.length === 0) {
      ok('D-1 「容器内使用」一节存在且要点齐全',
        `${Object.keys(points).length}/${Object.keys(points).length} 要点`);
    } else {
      bad('D-1 「容器内使用」一节要点齐全', `缺：${missing.join('、')}`);
    }
  }

  // ── D-2 文档里的 -c 路径与 common_config.py 的真实推导一致
  //     common_config.py: identities_root(home) = home / "identities"
  //     identity_path(ns, id, home) = identities_root(home) / slugify_for_path(ns) / "<id>.toml"
  const idRootRe = /def\s+identities_root[\s\S]{0,400}?base\s*\/\s*IDENTITIES_DIRNAME/.test(common);
  const idPathRe = /def\s+identity_path[\s\S]{0,600}?identities_root\(home\)[\s\S]{0,200}?slugify_for_path/.test(common);
  const docPathOk = /\$MQTT_AGENT_HOME\/identities\/<ns>\/<id>\.toml/.test(skill);
  if (idRootRe && idPathRe && docPathOk) {
    ok('D-2 文档 -c 路径与 common_config.py 真实推导一致',
      'common_config: identities_root=<home>/identities；identity_path=<ns_slug>/<id>.toml');
  } else {
    bad('D-2 文档 -c 路径与 common_config.py 真实推导一致',
      `common identities_root=${idRootRe} identity_path=${idPathRe} 文档=${docPathOk}`);
  }

  // ── D-3 禁写死 ~/.mqtt-agent 的告警 + 反例写法
  const warns = /禁写死|不是 `~\/\.mqtt-agent`|写死.{0,20}会指向/.test(skill);
  const hasBadExample = /✗ 错/.test(skill) && /-c ~\/\.mqtt-agent\/identities/.test(skill);
  const hasGoodExample = /✓ 对/.test(skill) && /-c "\$MQTT_AGENT_HOME\/identities/.test(skill);
  if (warns && hasBadExample && hasGoodExample) {
    ok('D-3 禁写死告警 + 反例/正例代码块齐全');
  } else {
    bad('D-3 禁写死告警 + 反例/正例代码块', `告警=${warns} 反例=${hasBadExample} 正例=${hasGoodExample}`);
  }

  // ── D-4 卷清单与 compose/Dockerfile/entrypoint 的实际落点一致
  const actual = {
    'compose MQTT_AGENT_HOME=/data/mqtt-agent': /MQTT_AGENT_HOME:\s*\/data\/mqtt-agent/.test(compose),
    'compose volumes /data:/data': /\/data:\/data/.test(compose),
    'Dockerfile 建点 /data/mqtt-agent': /mkdir -p \/data\/mqtt-agent/.test(dockerfile),
    'Dockerfile 建点 /data/webui-data': /mkdir -p .*\/data\/webui-data/.test(dockerfile),
    'entrypoint --data /data/webui-data': /--data \/data\/webui-data/.test(entrypoint),
  };
  const docHasThree = /\/data\/mqtt-agent/.test(skill) && /\/data\/webui-data/.test(skill) && /\/data\/broker-data/.test(skill);
  const missing = Object.entries(actual).filter(([, v]) => !v).map(([k]) => k);
  if (missing.length === 0 && docHasThree) {
    ok('D-4 卷清单与实际落点一致（compose/Dockerfile/entrypoint 三处互证）',
      'MQTT_AGENT_HOME=/data/mqtt-agent · --data=/data/webui-data · /data 整树在卷');
  } else {
    bad('D-4 卷清单与实际落点一致',
      `实际缺：${missing.join('、') || '无'}；文档三目录=${docHasThree}`);
  }

  // ── D-5 compose 两根数据根都在 /data 卷内
  const homeInVolume = /MQTT_AGENT_HOME:\s*\/data\//.test(compose);
  const dataInVolume = /--data \/data\/webui-data/.test(entrypoint);
  if (homeInVolume && dataInVolume) {
    ok('D-5 两根数据根都在 /data 卷内');
  } else {
    bad('D-5 两根数据根都在 /data 卷内', `MQTT_AGENT_HOME=${homeInVolume} --data=${dataInVolume}`);
  }

  // ── D-6 probe.sh layout 自检：**真跑**三档
  const hasLayout = /layout\)/.test(probeSh);
  if (!hasLayout) {
    bad('D-6 probe.sh layout 自检存在', '无 layout 分支');
  } else {
    const probePath = path.join(root, 'deploy/probe.sh');
    const runLayout = (env) => {
      try {
        const out = execFileSync('sh', [probePath, 'layout'], {
          env: Object.assign({}, process.env, env), encoding: 'utf-8', stdio: ['ignore', 'pipe', 'pipe'],
        });
        return { rc: 0, out };
      } catch (e) {
        return { rc: e.status === undefined ? -1 : e.status, out: (e.stdout || '') + (e.stderr || '') };
      }
    };
    // Git-Bash 的 MSYS 路径翻译会把 /data/... 变成本机路径 ⇒ 关掉翻译再跑，
    // 保证测的是探针本身而非 shell 的路径改写（容器内无此问题）。
    const cleanEnv = { MSYS_NO_PATHCONV: '1', MSYS2_ARG_CONV_EXCL: '*' };
    const good = runLayout(Object.assign({ MQTT_AGENT_HOME: '/data/mqtt-agent' }, cleanEnv));
    const badRoot = runLayout(Object.assign({ MQTT_AGENT_HOME: '/root/.mqtt-agent' }, cleanEnv));
    const unset = runLayout(Object.assign({}, cleanEnv));
    const unsetEnv = { ...cleanEnv };
    delete unsetEnv.MQTT_AGENT_HOME;
    const unsetRes = runLayout(unsetEnv);
    if (good.rc === 0 && badRoot.rc !== 0 && unsetRes.rc !== 0) {
      ok('D-6 layout 自检三档判据正确（对=绿 / 根不在卷内=红 / 未设置=红）',
        `good rc=${good.rc} badRoot rc=${badRoot.rc} unset rc=${unsetRes.rc}`);
    } else {
      bad('D-6 layout 自检三档判据正确',
        `good rc=${good.rc} badRoot rc=${badRoot.rc} unset rc=${unsetRes.rc}`);
    }
    void unset;
  }

  // ── D-7 nginx 透传 X-Forwarded-Proto（6a Secure cookie 前置）
  const hasHeader = /proxy_set_header\s+X-Forwarded-Proto\s+\$scheme/.test(nginx);
  const hasNote = /X-Forwarded-Proto/.test(nginx) && /Secure/.test(nginx);
  if (hasHeader && hasNote) {
    ok('D-7 nginx 样例透传 X-Forwarded-Proto + 有 6a Secure cookie 注记');
  } else {
    bad('D-7 nginx 样例透传 X-Forwarded-Proto', `header=${hasHeader} note=${hasNote}`);
  }

  // ── D-8 SKILL 版本号 = --expect-ver（批14 T4 参数化）
  //     判值钉死随批腐烂（0.6.2 硬编码）= 本探针「当前树 rc=1 三红」的根因
  //     之一；矩阵运行时从树内 SKILL 抽版本传入，错版本 fixture ⇒ rc1。
  const verRe = /\*\*skill 版本：(\d+\.\d+\.\d+)\*\*/;
  const m = skill.match(verRe);
  const ver = m ? m[1] : '(未找到)';
  if (!expectVerArg) {
    bad('D-8 SKILL 版本号 = --expect-ver',
      '未提供 --expect-ver（矩阵由树内 SKILL 抽版本传入；手工跑请带 --expect-ver <版本>）');
  } else if (ver === expectVerArg) {
    ok('D-8 SKILL 版本号 = --expect-ver', `版本行=${ver} 期望=${expectVerArg}`);
  } else {
    bad('D-8 SKILL 版本号 = --expect-ver', `实际=${ver} 期望=${expectVerArg}`);
  }

  // ── D-9 三副本 md5 一致 + bundle-check drift=0
  //     ⚠️ 三副本的「用户级」在主检出之外；worktree 里没有用户副本 ⇒
  //     这里只校「项目级 vs 用户级」（主检出实测），repo 侧 SKILL 不入 git。
  // 批14 T4 现代化：矩阵模式守卫——矩阵树根无用户级副本、发布门归收口
  // （T6），矩阵运行（MQTT_AGENT_MATRIX=1）显式跳过（⊘，不计红绿）；
  // 独立手工跑保留原判据。
  const matrixMode = process.env.MQTT_AGENT_MATRIX === '1';
  let md5Ok = false;
  let driftOk = false;
  let md5Detail = '';
  let driftDetail = '';
  if (matrixMode) {
    md5Detail = '矩阵模式显式跳过（发布门归收口；矩阵树根无用户级副本）';
    driftDetail = 'skipped(matrix)';
  }
  if (!matrixMode) try {
    const userSkill = path.join(process.env.USERPROFILE || '', '.zcode/skills/mqtt-agent/SKILL.md');
    if (fs.existsSync(userSkill)) {
      const a = fs.readFileSync(skillPath);
      const b = fs.readFileSync(userSkill);
      md5Ok = a.length === b.length && a.equals(b);
      md5Detail = md5Ok ? `两副本字节一致（${a.length} 字节）` : '项目级与用户级不一致';
    } else {
      md5Detail = '用户级副本不在本机（无法比对）';
    }
  } catch (e) { md5Detail = `比对失败：${e.message}`; }
  if (!matrixMode) try {
    const mainRepo = process.env.MQTT_AGENT_MAIN_REPO || root;
    const r = execFileSync('python',
      [path.join(mainRepo, '.agents/skills/mqtt-agent/scripts/agentc.py'), 'bundle-check'],
      { encoding: 'utf-8', stdio: ['ignore', 'pipe', 'pipe'] });
    driftOk = /drift=0/.test(r);
    const line = (r.match(/drift=\d+/) || ['drift=?'])[0];
    driftDetail = line;
  } catch (e) {
    const out = (e.stdout || '') + (e.stderr || '');
    driftOk = /drift=0/.test(out);
    driftDetail = (out.match(/drift=\d+/) || [`rc=${e.status}`])[0];
  }
  if (matrixMode) {
    console.log('⊘ D-9 三副本 md5 + bundle-check drift=0 —— 矩阵模式显式跳过'
      + '（发布门归收口；矩阵树根无用户级副本）');
  } else if (md5Ok && driftOk) {
    ok('D-9 三副本 md5 自证 + bundle-check drift=0（发布门）', `${md5Detail}；${driftDetail}`);
  } else {
    bad('D-9 三副本 md5 自证 + bundle-check drift=0', `${md5Detail}；${driftDetail}`);
  }

  return problems;
}

/** pre 档：旧版应红 */
function runPre(root, skillPath) {
  const problems = [];
  const ok = (n, d) => console.log(`✓ ${n}${d ? ' — ' + d : ''}`);
  const bad = (n, d) => { problems.push(n); console.log(`✗ ${n}${d ? ' — ' + d : ''}`); };

  const skill = read(skillPath);
  const compose = read(path.join(root, 'deploy/docker-compose.yml'));
  const probeSh = read(path.join(root, 'deploy/probe.sh'));
  const nginx = read(path.join(root, 'code/webui/nginx-sample.conf'));

  if (/###\s*容器内使用/.test(skill)) {
    ok('D-1 「容器内使用」一节存在（pre 预期红）');
  } else {
    bad('D-1 「容器内使用」一节存在（pre 预期红）', '旧版无该节');
  }
  if (/\$MQTT_AGENT_HOME\/identities\/<ns>\/<id>\.toml/.test(skill)) {
    ok('D-2 文档 -c 路径写法（pre 预期红）');
  } else {
    bad('D-2 文档 -c 路径写法（pre 预期红）', '旧版无 $MQTT_AGENT_HOME 拼法');
  }
  if (/禁写死|不是 `~\/\.mqtt-agent`/.test(skill)) {
    ok('D-3 禁写死告警（pre 预期红）');
  } else {
    bad('D-3 禁写死告警（pre 预期红）');
  }
  if (/layout\)/.test(probeSh)) {
    ok('D-6 layout 自检存在（pre 预期红）');
  } else {
    bad('D-6 layout 自检存在（pre 预期红）', '旧版无 layout 分支');
  }
  // ⚠️ pre 档断言的是**本批新增的注记**（Secure cookie 说明），
  //    不是 X-Forwarded-Proto 那行本身——**那行本来就存在**（v0.2.x 起就有）。
  //    断言错对象 ⇒ 探针对本批改动不敏感（pre 本就绿）。
  const preHasNote = /X-Forwarded-Proto/.test(nginx) && /Secure/.test(nginx);
  if (preHasNote) {
    ok('D-7 nginx 的 6a Secure cookie 注记（pre 预期红）');
  } else {
    bad('D-7 nginx 的 6a Secure cookie 注记（pre 预期红）', '旧版无该注记');
  }
  const m = skill.match(/\*\*skill 版本：(\d+\.\d+\.\d+)\*\*/);
  const ver = m ? m[1] : '(未找到)';
  // 批9 提版注：pre 档跑在旧版基线树（skill 版本=0.5.5 夹具），pre 预期红；
  //   post 档（runPost :180）断言 0.6.0。此处断言「非 0.6.0」= 旧基线形态。
  if (ver !== '0.6.2') {
    ok('D-8 SKILL 版本号 非 0.6.2（pre 旧基线夹具，预期形态）');
  } else {
    bad('D-8 SKILL 版本号 非 0.6.2（pre 旧基线夹具，预期形态）', `实际=${ver}`);
  }
  if (/卷内三目录语义/.test(compose)) {
    ok('D-5 compose 卷内三目录注释（pre 预期红）');
  } else {
    bad('D-5 compose 卷内三目录注释（pre 预期红）');
  }

  return problems;
}

// ─────────────────────────────────────── 主流程

const args = process.argv.slice(2);
function argOf(flag) {
  const i = args.indexOf(flag);
  return i >= 0 && args[i + 1] ? args[i + 1] : null;
}
const prePath = argOf('--pre');
const postPath = argOf('--post');
const preSkill = argOf('--pre-skill');
const postSkill = argOf('--post-skill');
const expectVerArg = argOf('--expect-ver');

// SKILL.md 不入 git（.gitignore 排除 .agents/skills/）⇒ worktree 里没有它；
// 落位靠磁盘三副本。故「被测树」与「SKILL 路径」**分开传**。
// 默认：被测树 = 本树；SKILL = 主检出的项目级副本 + 用户级副本。
const MAIN = process.env.MQTT_AGENT_MAIN_REPO || path.resolve(__dirname, '..', '..');
const defSkill = path.join(MAIN, '.agents/skills/mqtt-agent/SKILL.md');
const defUserSkill = path.join(process.env.USERPROFILE || '', '.zcode/skills/mqtt-agent/SKILL.md');

if (prePath && postPath) {
  console.log('=== 敏感度对比（pre 旧版 vs post 新版）===');
  const preProblems = runPre(prePath, preSkill || defSkill);
  console.log('');
  console.log('=== POST ===');
  const postProblems = runPost(postPath, postSkill || defSkill, expectVerArg);
  console.log('');
  if (postProblems.length) {
    console.log('✗ post 档有红项 ⇒ 新版未通过');
    process.exit(1);
  }
  if (!preProblems.length) {
    console.log('✗ pre 档全绿 ⇒ 探针对本批**不敏感**（等效于没验）');
    process.exit(1);
  }
  console.log(`✓ 敏感度成立：pre 有 ${preProblems.length} 项红 / post 全绿`);
  console.log('  （pre 红项：' + preProblems.map((p) => p.replace(/（pre 预期红）/, '')).join('、') + '）');
  process.exit(0);
}

const root = postPath || path.resolve(__dirname, '..', '..');
console.log(`=== ${postPath ? 'POST' : 'POST（当前树）'} · ${root} ===`);
const problems = runPost(root, postSkill || defSkill, expectVerArg);
console.log('');
if (problems.length) {
  console.log(`✗ 批 5 探针有 ${problems.length} 项红`);
  process.exit(1);
}
console.log('✓ 批 5 文档批（A-9 + compose/nginx 注记）验证通过');
process.exit(0);
