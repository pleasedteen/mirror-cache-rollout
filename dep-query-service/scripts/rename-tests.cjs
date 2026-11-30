// 测试编译后处理：
// 1) 给相对 import 补 .mjs 扩展名（ESM 要求显式扩展名）
// 2) 把测试入口移动到 dist/tests/e2e.mjs，其余编译产物丢弃（服务端由根 tsconfig 产出）
const fs = require('node:fs');
const path = require('node:path');

const root = path.join(__dirname, '..');
const stage = path.join(root, 'dist-test');
const targetDir = path.join(root, 'dist', 'tests');
fs.mkdirSync(targetDir, { recursive: true });

function walk(d, fn) {
  for (const name of fs.readdirSync(d)) {
    const full = path.join(d, name);
    if (fs.statSync(full).isDirectory()) walk(full, fn);
    else fn(full);
  }
}

walk(stage, (full) => {
  if (!full.endsWith('.js') || !full.includes(`${path.sep}tests${path.sep}`)) return;
  let src = fs.readFileSync(full, 'utf8');
  src = src.replace(/(from\s+['"])(\.\.?\/[^'"]+?)(['"])/g, (m, a, spec, b) => {
    if (spec.endsWith('.mjs')) return m;
    // 测试原本引用 ../src/common/*，搬到 dist/tests 后改为 ../src/common/*
    const fixed = spec.replace(/^(\.\.\/)common\//, '$1src/common/');
    return `${a}${fixed}.mjs${b}`;
  });
  const dest = path.join(targetDir, path.relative(path.join(stage, 'tests'), full).replace(/\.js$/, '.mjs'));
  fs.mkdirSync(path.dirname(dest), { recursive: true });
  fs.writeFileSync(dest, src);
});
fs.rmSync(stage, { recursive: true, force: true });
