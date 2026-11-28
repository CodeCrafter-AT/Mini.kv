import { MiniKV } from '@minikv/client';

async function main(): Promise<void> {
  const db = new MiniKV({ host: '127.0.0.1', port: 6380 });
  try {
    await db.set('name', 'Arpit');
    console.log('name:', await db.get('name'));
    console.log('visits:', await db.incr('visits'));
    await db.expire('name', 60);
    console.log('ttl(name):', await db.ttl('name'));
    await db.delete('name');
  } finally {
    await db.close();
  }
}

void main();
