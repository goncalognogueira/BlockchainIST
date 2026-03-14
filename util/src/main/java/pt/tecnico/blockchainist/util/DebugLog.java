package pt.tecnico.blockchainist.util;

public class DebugLog {
    // The debug flag is set based on the system property "debug". If the property is not set, it defaults to false.
    private static final boolean DEBUG = Boolean.parseBoolean(System.getProperty("debug", "false"));

    public static void log(String message) {
        if (DEBUG) {
            System.err.println("[DEBUG] " + message);
        }
    }

    public static void log(String category, String message) {
        if (DEBUG) {
            System.err.println("[DEBUG] [" + category + "] " + message);
        }
    }

    public static boolean isDebugEnabled() {
        return DEBUG;
    }
}
