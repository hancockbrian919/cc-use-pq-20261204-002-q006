import { commands, commandAliases, run } from '../service.mjs';
import { AuditError, date, fromStdin, need, str } from '../values.mjs';

function argumentsFor(argv) {
  const used = new Set();
  let file = 'coldchain.sqlite';
  let now = Date.now();
  let i = 0;
  while (argv[i] === '--db' || argv[i] === '--at') {
    const option = argv[i++];
    need(!used.has(option), 'duplicate_option', '参数重复：' + option);
    used.add(option);
    const argument = argv[i++];
    if (option === '--db') file = str(argument, 'db', 1024);
    else now = date(argument, 'at');
  }
  const command = argv[i];
  need(i + 1 === argv.length && (Object.hasOwn(commands, command) || Object.hasOwn(commandAliases, command)),
    'command_unknown', '使用 --help 查看命令');
  return { file, command, now };
}

const argv = process.argv.slice(2);
try {
  if (!argv.length || (argv.length === 1 && argv[0] === '--help')) {
    console.log('用法  node bin/coldmq.mjs [--db 数据库] [--at UTC] 命令 <请求.json');
    for (const [name, purpose] of Object.entries(commands)) console.log('  ' + name.padEnd(20) + purpose);
  } else {
    const options = argumentsFor(argv);
    const input = await fromStdin(process.stdin);
    console.log(JSON.stringify(run(options.file, options.command, input, options.now)));
  }
} catch (error) {
  const contract = error instanceof AuditError;
  console.error(JSON.stringify({ error: contract ? error.code : 'operation_failed',
    message: contract ? error.message : '无法完成本地审计操作' }));
  process.exitCode = contract ? 2 : 1;
}
