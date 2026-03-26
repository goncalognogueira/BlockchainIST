package pt.tecnico.blockchainist.sequencer;


public class SequencerMain {

    public static void main(String[] args) {

        System.out.println(SequencerMain.class.getSimpleName());

        // Check arguments
        if (args.length < 3) {
            System.err.println("Argument(s) missing!");
            printUsage();
            return;
        }

        // Parse arguments
        String[] names = {"port", "Max block size", "Block timeout"};
        int[] values = {-1, -1, -1};

        for (int i = 0; i <= 2; i++){
            try {
                values[i] = Integer.parseInt(args[i]);
            } catch (NumberFormatException e) {
                System.err.println(names[i] + " must be an integer!");
                printUsage();
                return;
            }

            if (i == 0 && (values[i] > 65535 || values[i] < 0)){
                System.err.println(names[i] + " number out of range (0-65535): " + values[i]);
                printUsage();
                return;
            }

            if (i > 0 && values[i] <= 0){
                System.err.println(names[i] + " must be positive: " + values[i]);
                printUsage();
                return;
            }
        }

        // Start server
        SequencerServer server = new SequencerServer(values[0], values[1], values[2]);
        try {
            server.start();
            server.blockUntilShutdown();
        } catch (InterruptedException e) {
            e.printStackTrace();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private static void printUsage() {
        System.err.println("Usage: mvn exec:java -Dexec.args=\"<port> <maxBlockSize> <blockTimeout>\" [-Ddebug]");
    }
}