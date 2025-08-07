import java.io.*;
import java.net.*;
import java.text.ParseException;
import java.util.*;

public class Actions extends Thread {
    ObjectInputStream in;
    ObjectOutputStream out;
    String[][] workers; // Stores IP and port info for worker nodes
    HashMap<Integer, ObjectOutputStream> connectionsOut; // Map for output streams to different connections
    int counterID;

    // --- Helper Interfaces ---

    /**
     * A task to be executed on a worker connection.
     */
    private interface WorkerTask {
        void execute(ObjectOutputStream outWorker, ObjectInputStream inWorker) throws IOException, ClassNotFoundException;
    }

    /**
     * A map task for querying all workers.
     * @param <T> The type of the partial result from a worker.
     */
    private interface WorkerMapTask<T> {
        void send(ObjectOutputStream outWorker) throws IOException;
        T receive(ObjectInputStream inWorker) throws IOException, ClassNotFoundException;
    }


    public Actions(Socket connection, String[][] workers, HashMap<Integer, ObjectOutputStream> connectionsOut, int counterID) {
        try {
            this.out = new ObjectOutputStream(connection.getOutputStream());
            this.in = new ObjectInputStream(connection.getInputStream());
            this.workers = workers;
            this.connectionsOut = connectionsOut;
            this.counterID = counterID;
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    // --- Helper Methods ---

    /**
     * Connects to a single worker and executes a task.
     *
     * @param workerId The ID of the worker to connect to.
     * @param task     The task to execute.
     */
    private void connectToWorker(int workerId, WorkerTask task) {
        Socket workerSocket = null;
        ObjectOutputStream outWorker = null;
        ObjectInputStream inWorker = null;
        try {
            String workerIP = workers[workerId][0];
            int workerPort = Integer.parseInt(workers[workerId][1]);
            workerSocket = new Socket(workerIP, workerPort);
            outWorker = new ObjectOutputStream(workerSocket.getOutputStream());
            inWorker = new ObjectInputStream(workerSocket.getInputStream());
            task.execute(outWorker, inWorker);
        } catch (IOException | ClassNotFoundException e) {
            e.printStackTrace();
        } finally {
            try {
                if (inWorker != null) inWorker.close();
                if (outWorker != null) outWorker.close();
                if (workerSocket != null) workerSocket.close();
            } catch (IOException e) {
                e.printStackTrace();
            }
        }
    }

    /**
     * Sends a task to all workers and collects their results.
     *
     * @param task The map task to execute on all workers.
     * @param <T>  The type of the partial results.
     * @return A list of partial results from all workers.
     */
    private <T> ArrayList<T> mapToAllWorkers(WorkerMapTask<T> task) {
        ArrayList<T> allResults = new ArrayList<>();
        for (int i = 0; i < workers.length; i++) {
            final int workerId = i;
            connectToWorker(workerId, new WorkerTask() {
                @Override
                public void execute(ObjectOutputStream outWorker, ObjectInputStream inWorker) throws IOException, ClassNotFoundException {
                    task.send(outWorker);
                    T partialResult = task.receive(inWorker);
                    allResults.add(partialResult);
                }
            });
        }
        return allResults;
    }

    /**
     * Forwards results to a reducer and gets the final aggregated result.
     *
     * @param role       The role for the reducer.
     * @param allResults The list of partial results to reduce.
     * @param <T>        The type of the partial results.
     * @param <R>        The type of the final result.
     * @return The final result from the reducer.
     */
    private <T, R> R reduce(String role, ArrayList<T> allResults) {
        Socket reducerSocket = null;
        ObjectOutputStream outReducer = null;
        ObjectInputStream inReducer = null;
        R finalResult = null;
        try {
            reducerSocket = new Socket("127.0.0.1", 4325);
            outReducer = new ObjectOutputStream(reducerSocket.getOutputStream());
            inReducer = new ObjectInputStream(reducerSocket.getInputStream());

            outReducer.writeObject(role);
            outReducer.flush();
            outReducer.writeObject(workers.length);
            outReducer.flush();
            for (T partial : allResults) {
                outReducer.writeObject(partial);
                outReducer.flush();
            }

            finalResult = (R) inReducer.readObject();

        } catch (IOException | ClassNotFoundException e) {
            e.printStackTrace();
        } finally {
            try {
                if (inReducer != null) inReducer.close();
                if (outReducer != null) outReducer.close();
                if (reducerSocket != null) reducerSocket.close();
            } catch (IOException e) {
                e.printStackTrace();
            }
        }
        return finalResult;
    }


    /**
     * Main logic for handling client and manager requests.
     */
    public void run() {
        try {
            final String role = (String) in.readObject();

            if ("manager".equals(role)) {
                handleManagerAddStores();
            } else if ("findStore".equals(role) || "findProduct".equals(role) || "findProduct2".equals(role) || "remove".equals(role)) {
                handleSimpleStoreRequest(role);
            } else if ("AmountInc".equals(role) || "AmountDec".equals(role)) {
                handleAmountChangeRequest(role);
            } else if ("NewProduct".equals(role)) {
                handleNewProductRequest();
            } else if ("storeType".equals(role) || "productCategory".equals(role)) {
                handleMapReduceRequest(role);
            } else if ("client".equals(role) || "filter".equals(role)) {
                handleClientMapReduceRequest(role);
            } else if ("fetchProducts".equals(role)) {
                handleFetchProductsRequest();
            } else if ("purchase".equals(role)) {
                handlePurchaseRequest();
            } else if ("rate".equals(role)) {
                handleRateRequest();
            }

        } catch (IOException | ClassNotFoundException e) {
            e.printStackTrace();
        } finally {
            try {
                if (in != null) in.close();
                if (out != null) out.close();
            } catch (IOException e) {
                e.printStackTrace();
            }
        }
    }

    // --- Request Handlers ---

    private void handleManagerAddStores() throws IOException, ClassNotFoundException {
        ArrayList<Store> stores = (ArrayList<Store>) in.readObject();
        final int[] successCount = {0}; // Use an array to be modifiable from inner class

        for (final Store store : stores) {
            int workerId = Math.abs(store.getStoreName().hashCode()) % workers.length;
            connectToWorker(workerId, new WorkerTask() {
                public void execute(ObjectOutputStream outWorker, ObjectInputStream inWorker) throws IOException, ClassNotFoundException {
                    outWorker.writeObject("manager");
                    outWorker.flush();
                    outWorker.writeObject(store);
                    outWorker.flush();
                    String response = (String) inWorker.readObject();
                    if ("Store(s) added successfully".equals(response)) {
                        successCount[0]++;
                    }
                }
            });
        }

        if (successCount[0] == stores.size()) {
            out.writeObject("Store(s) added successfully");
        } else {
            out.writeObject("Some stores failed to add");
        }
        out.flush();
    }

    private void handleSimpleStoreRequest(final String role) throws IOException, ClassNotFoundException {
        final String storeName = (String) in.readObject();
        final String productName = (role.equals("findProduct") || role.equals("findProduct2") || role.equals("remove")) ? (String) in.readObject() : null;
        int workerId = Math.abs(storeName.hashCode()) % workers.length;

        connectToWorker(workerId, new WorkerTask() {
            public void execute(ObjectOutputStream outWorker, ObjectInputStream inWorker) throws IOException, ClassNotFoundException {
                outWorker.writeObject(role);
                outWorker.flush();
                outWorker.writeObject(storeName);
                outWorker.flush();
                if (productName != null) {
                    outWorker.writeObject(productName);
                    outWorker.flush();
                }
                String response = (String) inWorker.readObject();
                out.writeObject(response);
                out.flush();
            }
        });
    }

    private void handleAmountChangeRequest(final String role) throws IOException, ClassNotFoundException {
        final String storeName = (String) in.readObject();
        final String productName = (String) in.readObject();
        final int amount = in.readInt();
        int workerId = Math.abs(storeName.hashCode()) % workers.length;

        connectToWorker(workerId, new WorkerTask() {
            public void execute(ObjectOutputStream outWorker, ObjectInputStream inWorker) throws IOException, ClassNotFoundException {
                outWorker.writeObject(role);
                outWorker.flush();
                outWorker.writeObject(storeName);
                outWorker.flush();
                outWorker.writeObject(productName);
                outWorker.flush();
                outWorker.writeInt(amount);
                outWorker.flush();
                String response = (String) inWorker.readObject();
                out.writeObject(response);
                out.flush();
            }
        });
    }

    private void handleNewProductRequest() throws IOException, ClassNotFoundException {
        final String storeName = (String) in.readObject();
        final Product product = (Product) in.readObject();
        int workerId = Math.abs(storeName.hashCode()) % workers.length;

        connectToWorker(workerId, new WorkerTask() {
            public void execute(ObjectOutputStream outWorker, ObjectInputStream inWorker) throws IOException, ClassNotFoundException {
                outWorker.writeObject("NewProduct");
                outWorker.flush();
                outWorker.writeObject(storeName);
                outWorker.flush();
                outWorker.writeObject(product);
                outWorker.flush();
                String response = (String) inWorker.readObject();
                out.writeObject(response);
                out.flush();
            }
        });
    }

    private void handleMapReduceRequest(final String role) throws IOException, ClassNotFoundException {
        final String category = (String) in.readObject();

        ArrayList<Map<String, Integer>> allResults = mapToAllWorkers(new WorkerMapTask<Map<String, Integer>>() {
            public void send(ObjectOutputStream outWorker) throws IOException {
                outWorker.writeObject(role);
                outWorker.flush();
                outWorker.writeObject(category);
                outWorker.flush();
            }
            public Map<String, Integer> receive(ObjectInputStream inWorker) throws IOException, ClassNotFoundException {
                return (Map<String, Integer>) inWorker.readObject();
            }
        });

        Map<String, Integer> finalResult = reduce(role, allResults);
        out.writeObject(finalResult);
        out.flush();
    }

    private void handleClientMapReduceRequest(final String role) throws IOException, ClassNotFoundException {
        final MapReduceRequest request = (MapReduceRequest) in.readObject();

        ArrayList<ArrayList<Store>> allResults = mapToAllWorkers(new WorkerMapTask<ArrayList<Store>>() {
            public void send(ObjectOutputStream outWorker) throws IOException {
                outWorker.writeObject(role);
                outWorker.flush();
                outWorker.writeObject(request);
                outWorker.flush();
            }
            public ArrayList<Store> receive(ObjectInputStream inWorker) throws IOException, ClassNotFoundException {
                return (ArrayList<Store>) inWorker.readObject();
            }
        });

        ArrayList<Store> finalResult = reduce(role, allResults);
        out.writeObject(finalResult);
        out.flush();
    }

    private void handleFetchProductsRequest() throws IOException, ClassNotFoundException {
        final String storeName = (String) in.readObject();
        int workerId = Math.abs(storeName.hashCode()) % workers.length;

        connectToWorker(workerId, new WorkerTask() {
            public void execute(ObjectOutputStream outWorker, ObjectInputStream inWorker) throws IOException, ClassNotFoundException {
                outWorker.writeObject("fetchProducts");
                outWorker.flush();
                outWorker.writeObject(storeName);
                outWorker.flush();
                ArrayList<Product> response = (ArrayList<Product>) inWorker.readObject();
                out.writeObject(response);
                out.flush();
            }
        });
    }

    private void handlePurchaseRequest() throws IOException, ClassNotFoundException {
        final Purchase purchase = (Purchase) in.readObject();
        final String storeName = (String) in.readObject(); // Assuming the second object is the store name
        int workerId = Math.abs(storeName.hashCode()) % workers.length;

        connectToWorker(workerId, new WorkerTask() {
            public void execute(ObjectOutputStream outWorker, ObjectInputStream inWorker) throws IOException, ClassNotFoundException {
                outWorker.writeObject("purchase");
                outWorker.flush();
                outWorker.writeObject(purchase);
                outWorker.flush();
                outWorker.writeObject(storeName);
                outWorker.flush();
                String response = (String) inWorker.readObject();
                out.writeObject(response);
                out.flush();
            }
        });
    }

    private void handleRateRequest() throws IOException, ClassNotFoundException {
        final String storeName = (String) in.readObject();
        final int rating = (int) in.readObject();
        int workerId = Math.abs(storeName.hashCode()) % workers.length;

        connectToWorker(workerId, new WorkerTask() {
            public void execute(ObjectOutputStream outWorker, ObjectInputStream inWorker) throws IOException, ClassNotFoundException {
                outWorker.writeObject("rate");
                outWorker.flush();
                outWorker.writeObject(storeName);
                outWorker.flush();
                outWorker.writeObject(rating);
                outWorker.flush();
                String response = (String) inWorker.readObject();
                out.writeObject(response);
                out.flush();
            }
        });
    }
}
