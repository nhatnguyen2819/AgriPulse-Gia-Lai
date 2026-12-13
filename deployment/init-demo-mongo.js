// Runs only when the isolated demo volume is first initialized.
// No account, session or business record is imported from development.
const demo = db.getSiblingDB('agripulse_demo');
demo.createUser({
  user: process.env.DEMO_MONGO_USERNAME,
  pwd: process.env.DEMO_MONGO_PASSWORD,
  roles: [
    { role: 'readWrite', db: 'agripulse_demo' },
    { role: 'dbAdmin', db: 'agripulse_demo' }
  ]
});
