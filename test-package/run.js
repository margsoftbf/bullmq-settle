import { execFileSync } from 'node:child_process';
import { cpSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, join, relative } from 'node:path';

const root = join(import.meta.dirname, '..');
const fixtures = join(import.meta.dirname, 'fixtures');
const examples = join(root, 'examples');
const bullmq = `bullmq@${process.env.BULLMQ_VERSION ?? '6'}`;
const workspace = mkdtempSync(join(tmpdir(), 'bullmq-settle-'));

const run = (command, args, cwd) => {
  execFileSync(command, args, { cwd, stdio: 'inherit' });
};

const packLibrary = () => {
  run('npm', ['pack', '--silent', '--pack-destination', workspace], root);
  const tarball = readdirSync(workspace).find((file) => file.endsWith('.tgz'));
  if (!tarball) throw new Error('npm pack did not create a tarball');
  return join(workspace, tarball);
};

const listProjects = (directory) => readdirSync(directory).map((name) => join(directory, name));

const isSource = (path) => !path.includes('node_modules');

const testProject = (source, tarball) => {
  const project = join(workspace, basename(source));
  cpSync(source, project, { recursive: true, filter: (path) => isSource(relative(source, path)) });
  writeFileSync(join(project, '.npmrc'), 'audit=false\nfund=false\n');
  run('npm', ['install', '--silent', '--no-save', tarball, bullmq], project);
  run('npm', ['test'], project);
};

try {
  const tarball = packLibrary();
  for (const project of [...listProjects(fixtures), ...listProjects(examples)]) {
    testProject(project, tarball);
  }
} finally {
  rmSync(workspace, { recursive: true, force: true });
}
