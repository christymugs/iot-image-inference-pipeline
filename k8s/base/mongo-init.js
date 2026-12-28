// Runs once, on an empty data volume. The application never uses the root user.
db.getSiblingDB(process.env.MONGO_DATABASE).createUser({
  user: process.env.MONGO_APP_USERNAME,
  pwd: process.env.MONGO_APP_PASSWORD,
  roles: [{ role: "readWrite", db: process.env.MONGO_DATABASE }],
});
