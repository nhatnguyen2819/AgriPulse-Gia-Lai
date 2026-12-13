// Private single-node replica set supports the existing journal transactions.
// Never prints a URI, credential or raw connection exception.
const credentials = encodeURIComponent(process.env.DEMO_MONGO_ROOT_USERNAME) + ':' +
  encodeURIComponent(process.env.DEMO_MONGO_ROOT_PASSWORD);
for (let attempt = 0; attempt < 60; attempt++) {
  try {
    const connection = new Mongo('mongodb://' + credentials +
      '@mongo:27017/admin?directConnection=true&serverSelectionTimeoutMS=1000');
    const admin = connection.getDB('admin');
    const hello = admin.runCommand({ hello: 1 });
    if (hello.isWritablePrimary && hello.setName === 'demo-rs') {
      print('Demo replica set ready');
      quit(0);
    }
    const result = admin.runCommand({ replSetInitiate: {
      _id: 'demo-rs', members: [{ _id: 0, host: 'mongo:27017' }]
    }});
    if (!result.ok && result.code !== 23) {
      print('Waiting for demo replica initialization');
    }
  } catch (_) {
    // Startup may still be in progress; credentials are never echoed.
  }
  sleep(1000);
}
print('Demo replica set did not become ready');
quit(1);
