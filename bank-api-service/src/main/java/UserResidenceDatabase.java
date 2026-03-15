import redis.clients.jedis.Jedis;

/**
 * User residence database backed by Redis
 */
public class UserResidenceDatabase {
    private static final String REDIS_HOST = "10.241.114.209";
    private static final int REDIS_PORT = 6379;

    private final Jedis jedis;

    public UserResidenceDatabase() {
        this.jedis = new Jedis(REDIS_HOST, REDIS_PORT);
    }

    /**
     * Returns the user's country/state of residence from Redis
     */
    public String getUserResidence(String user) {
        String residence = jedis.get(user);

        if (residence == null) {
            throw new RuntimeException("user " + user + " doesn't exist in Redis");
        }

        return residence;
    }
}