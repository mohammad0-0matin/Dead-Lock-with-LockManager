import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.*;

/**
 * LockManager - A deadlock detection and recovery system
 * 
 * This class manages locks for multiple threads and automatically
 * detects and resolves deadlock situations.
 * 
 * Key Features:
 * - Create named locks on demand
 * - Track which thread holds which lock
 * - Track which thread is waiting for which lock
 * - Background thread continuously checks for deadlocks
 * - Automatic deadlock resolution based on sleep order
 */
public class LockManager {
    
    // ============================================================
    // DATA STRUCTURES
    // ============================================================
    
    /**
     * Stores all created locks
     * Key: lock name (e.g., "A", "B", "C")
     * Value: the actual ReentrantLock object
     */
    private final Map<String, ReentrantLock> locks = new ConcurrentHashMap<>();
    
    /**
     * Tracks which thread is waiting for which lock
     * Key: the thread that is waiting
     * Value: the name of the lock it's waiting for
     * 
     * Example: Thread-1 -> "B" means Thread-1 is waiting for lock B
     */
    private final Map<Thread, String> waitingFor = new ConcurrentHashMap<>();
    
    /**
     * Tracks which thread currently holds which lock
     * Key: lock name
     * Value: the thread that owns this lock
     * 
     * Example: "A" -> Thread-1 means lock A is held by Thread-1
     */
    private final Map<String, Thread> heldBy = new ConcurrentHashMap<>();
    
    /**
     * Tracks all locks held by each thread
     * Key: thread
     * Value: set of lock names held by this thread
     * 
     * Example: Thread-1 -> {"A", "B"} means Thread-1 holds locks A and B
     */
    private final Map<Thread, Set<String>> locksHeldByThread = new ConcurrentHashMap<>();
    
    /**
     * Records the order in which threads went to sleep/wait state
     * The last thread to sleep will be the first to receive resources
     * during deadlock recovery
     * 
     * Example: [Thread-1, Thread-2, Thread-3]
     * Thread-3 went to sleep last, so it gets resources first
     */
    private final List<Thread> sleepOrder = Collections.synchronizedList(new ArrayList<>());
    
    /**
     * The background thread that continuously checks for deadlocks
     */
    private final Thread deadlockDetector;
    
    /**
     * Flag to control the deadlock detector thread
     * When false, the detector thread will stop
     */
    private volatile boolean running = true;
    
    /**
     * Lock for synchronizing deadlock detection and resolution
     */
    private final Object monitorLock = new Object();
    
    // ============================================================
    // CONSTRUCTOR
    // ============================================================
    
    /**
     * Creates a new LockManager and starts the deadlock detector thread
     */
    public LockManager() {
        System.out.println("============================================================");
        System. out.println("       LockManager initialized");
        System. out.println("============================================================\n");
        
        // Create and start the deadlock detector thread
        deadlockDetector = new Thread(() -> {
            System.out.println("[DeadlockDetector] Started monitoring for deadlocks.. .\n");
            
            while (running) {
                try {
                    // Check for deadlocks every 100 milliseconds
                    Thread.sleep(100);
                    
                    // Perform deadlock detection
                    detectAndResolveDeadlock();
                    
                } catch (InterruptedException e) {
                    // Thread was interrupted, exit gracefully
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            
            System.out. println("[DeadlockDetector] Stopped.");
        }, "DeadlockDetector");
        
        // Set as daemon thread so it doesn't prevent JVM shutdown
        deadlockDetector.setDaemon(true);
        
        // Start the detector
        deadlockDetector.start();
    }
    
    // ============================================================
    // PUBLIC METHODS - Lock Management
    // ============================================================
    
    /**
     * Creates a new lock with the specified name
     * If the lock already exists, this method does nothing
     * 
     * @param lockName the unique name for the lock
     */
    public void createLock(String lockName) {
        // putIfAbsent: only adds if the key doesn't exist
        // This prevents overwriting existing locks
        locks.putIfAbsent(lockName, new ReentrantLock());
        
        System.out. println("[LockManager] Lock '" + lockName + "' created.");
    }
    
    /**
     * Attempts to acquire a lock for the current thread
     * This method will block until the lock is acquired
     * 
     * @param lockName the name of the lock to acquire
     * @throws InterruptedException if the thread is interrupted while waiting
     */
    public void acquireLock(String lockName) throws InterruptedException {
        // Get the lock object
        ReentrantLock lock = locks.get(lockName);
        
        // Check if the lock exists
        if (lock == null) {
            throw new IllegalArgumentException("Lock '" + lockName + "' does not exist!");
        }
        
        // Get reference to the current thread
        Thread currentThread = Thread.currentThread();
        
        System.out.println("[" + currentThread.getName() + "] Attempting to acquire lock '" + lockName + "'...");
        
        // Record that this thread is now waiting for this lock
        // This is crucial for deadlock detection! 
        waitingFor.put(currentThread, lockName);
        
        // Record the time this thread started waiting
        // Threads that started waiting later will get priority in deadlock resolution
        synchronized (sleepOrder) {
            if (!sleepOrder. contains(currentThread)) {
                sleepOrder.add(currentThread);
            }
        }
        
        // Try to acquire the lock
        // We use a loop because the lock might be transferred to us during deadlock resolution
        while (! tryAcquireLock(lockName, currentThread)) {
            // Wait and check again
            // The monitorLock is used to wait/notify during deadlock resolution
            synchronized (monitorLock) {
                monitorLock.wait(50); // Wait 50ms then check again
            }
        }
        
        // Lock acquired successfully! 
        // Remove from waiting list
        waitingFor.remove(currentThread);
        
        System.out.println("[" + currentThread.getName() + "] Successfully acquired lock '" + lockName + "'.");
    }
    
    /**
     * Releases a lock held by the current thread
     * 
     * @param lockName the name of the lock to release
     */
    public void releaseLock(String lockName) {
        Thread currentThread = Thread. currentThread();
        
        synchronized (monitorLock) {
            // Check if this thread actually holds the lock
            Thread holder = heldBy. get(lockName);
            
            if (holder == currentThread) {
                // Remove from heldBy map
                heldBy.remove(lockName);
                
                // Remove from the thread's lock set
                Set<String> threadLocks = locksHeldByThread.get(currentThread);
                if (threadLocks != null) {
                    threadLocks.remove(lockName);
                    
                    // If thread holds no more locks, remove from sleep order
                    if (threadLocks. isEmpty()) {
                        sleepOrder. remove(currentThread);
                        locksHeldByThread.remove(currentThread);
                    }
                }
                
                System.out.println("[" + currentThread. getName() + "] Released lock '" + lockName + "'.");
                
                // Notify waiting threads that a lock is available
                monitorLock.notifyAll();
            } else {
                System.out.println("[" + currentThread. getName() + "] ERROR: Does not hold lock '" + lockName + "'!");
            }
        }
    }
    
    /**
     * Stops the deadlock detector thread and shuts down the LockManager
     */
    public void shutdown() {
        System.out.println("\n[LockManager] Shutting down...");
        running = false;
        deadlockDetector. interrupt();
    }
    
    // ============================================================
    // PRIVATE METHODS - Lock Acquisition
    // ============================================================
    
    /**
     * Attempts to acquire a lock for a specific thread
     * This is a non-blocking operation
     * 
     * @param lockName the name of the lock
     * @param thread the thread that wants the lock
     * @return true if the lock was acquired, false otherwise
     */
    private boolean tryAcquireLock(String lockName, Thread thread) {
        synchronized (monitorLock) {
            // Check who currently holds this lock
            Thread currentHolder = heldBy.get(lockName);
            
            // Case 1: Lock is free (no one holds it)
            // Case 2: This thread already holds it (reentrant)
            if (currentHolder == null || currentHolder == thread) {
                // Acquire the lock
                heldBy. put(lockName, thread);
                
                // Add to the thread's lock set
                locksHeldByThread.computeIfAbsent(thread, k -> ConcurrentHashMap. newKeySet()).add(lockName);
                
                return true;
            }
            
            // Lock is held by another thread
            return false;
        }
    }
    
    // ============================================================
    // PRIVATE METHODS - Deadlock Detection
    // ============================================================
    
    /**
     * Main method that checks for deadlock and resolves it if found
     * This method is called periodically by the detector thread
     */
    private void detectAndResolveDeadlock() {
        synchronized (monitorLock) {
            // Step 1: Build the wait-for graph
            // This graph shows which thread is waiting for which other thread
            Map<Thread, Thread> waitForGraph = buildWaitForGraph();
            
            // Step 2: Find any cycles in the graph
            // A cycle means deadlock! 
            Set<Thread> deadlockedThreads = findDeadlockedThreads(waitForGraph);
            
            // Step 3: If deadlock found, resolve it
            if (!deadlockedThreads.isEmpty()) {
                announceDeadlock(deadlockedThreads);
                resolveDeadlock(deadlockedThreads);
            }
        }
    }
    
    /**
     * Builds a wait-for graph from current state
     * 
     * The graph is represented as a Map where:
     * - Key: a thread that is waiting
     * - Value: the thread it's waiting for (the one holding the lock it needs)
     * 
     * Example:
     *   Thread-1 waiting for lock B, which is held by Thread-2
     *   Graph: Thread-1 -> Thread-2
     * 
     * @return the wait-for graph
     */
    private Map<Thread, Thread> buildWaitForGraph() {
        Map<Thread, Thread> graph = new HashMap<>();
        
        // For each waiting thread... 
        for (Map.Entry<Thread, String> entry : waitingFor.entrySet()) {
            Thread waitingThread = entry. getKey();      // The thread that is waiting
            String lockName = entry.getValue();          // The lock it wants
            Thread holdingThread = heldBy.get(lockName); // Who has the lock? 
            
            // If someone else holds the lock, add edge to graph
            if (holdingThread != null && holdingThread != waitingThread) {
                graph.put(waitingThread, holdingThread);
            }
        }
        
        return graph;
    }
    
    /**
     * Finds all threads involved in a deadlock cycle
     * Uses Depth-First Search (DFS) to detect cycles
     * 
     * @param graph the wait-for graph
     * @return set of threads in the deadlock, empty if no deadlock
     */
    private Set<Thread> findDeadlockedThreads(Map<Thread, Thread> graph) {
        Set<Thread> visited = new HashSet<>();     // Threads we've seen
        Set<Thread> inStack = new HashSet<>();     // Threads in current DFS path
        Set<Thread> cycleNodes = new HashSet<>();  // Threads in the cycle
        
        // Start DFS from each thread
        for (Thread thread : graph.keySet()) {
            if (detectCycleDFS(thread, graph, visited, inStack, cycleNodes)) {
                return cycleNodes;
            }
        }
        
        return Collections.emptySet();
    }
    
    /**
     * DFS helper method to detect cycles
     * 
     * Algorithm:
     * 1. If current thread is already in the current path (inStack), we found a cycle! 
     * 2. If already visited and not in stack, no cycle through this path
     * 3. Otherwise, continue DFS to the next thread
     * 
     * @param current the current thread being examined
     * @param graph the wait-for graph
     * @param visited set of all visited threads
     * @param inStack set of threads in current DFS path
     * @param cycleNodes output set to collect cycle members
     * @return true if a cycle was found
     */
    private boolean detectCycleDFS(Thread current,
                                    Map<Thread, Thread> graph,
                                    Set<Thread> visited,
                                    Set<Thread> inStack,
                                    Set<Thread> cycleNodes) {
        
        // If this thread is already in current path, we found a cycle! 
        if (inStack.contains(current)) {
            cycleNodes.add(current);
            return true;
        }
        
        // If already visited (and not in stack), no cycle here
        if (visited.contains(current)) {
            return false;
        }
        
        // Mark as visited and add to current path
        visited. add(current);
        inStack.add(current);
        
        // Follow the edge to the next thread
        Thread next = graph.get(current);
        if (next != null) {
            if (detectCycleDFS(next, graph, visited, inStack, cycleNodes)) {
                // Cycle found!  Add current thread to cycle nodes
                cycleNodes. add(current);
                return true;
            }
        }
        
        // Backtrack: remove from current path
        inStack.remove(current);
        return false;
    }
    
    // ============================================================
    // PRIVATE METHODS - Deadlock Resolution
    // ============================================================
    
    /**
     * Prints information about the detected deadlock
     * 
     * @param deadlockedThreads the threads involved in the deadlock
     */
    private void announceDeadlock(Set<Thread> deadlockedThreads) {
        System. out.println("\n============================================================");
        System.out.println("  DEADLOCK DETECTED!");
        System.out.println("============================================================");
        System.out.println("Threads involved in deadlock:");
        
        for (Thread t : deadlockedThreads) {
            String waitingLock = waitingFor.get(t);
            Set<String> holding = locksHeldByThread.getOrDefault(t, Collections.emptySet());
            
            System.out.println("  - " + t.getName() + 
                             " | Holding: " + holding + 
                             " | Waiting for: '" + waitingLock + "'");
        }
        
        System.out. println("============================================================\n");
    }
    
    /**
     * Resolves the deadlock by reassigning locks
     * 
     * Strategy:
     * 1. Sort deadlocked threads by sleep order (last to sleep = first to resolve)
     * 2. For each thread (in reverse sleep order):
     *    - Take the lock it needs from whoever has it
     *    - Give the lock to this thread
     * 
     * @param deadlockedThreads the threads involved in the deadlock
     */
    private void resolveDeadlock(Set<Thread> deadlockedThreads) {
        System.out.println("🔧 Starting deadlock resolution...\n");
        System.out.println("Resolution strategy: Last thread to sleep gets resources first\n");
        
        // Get threads in reverse sleep order
        // The thread that went to sleep LAST will be processed FIRST
        List<Thread> orderedThreads = new ArrayList<>();
        
        synchronized (sleepOrder) {
            // Iterate from end to beginning (reverse order)
            for (int i = sleepOrder.size() - 1; i >= 0; i--) {
                Thread t = sleepOrder. get(i);
                if (deadlockedThreads. contains(t)) {
                    orderedThreads.add(t);
                }
            }
        }
        
        System.out.println("Resolution order:");
        for (int i = 0; i < orderedThreads.size(); i++) {
            System.out.println("  " + (i + 1) + ".  " + orderedThreads.get(i).getName());
        }
        System.out.println();
        
        // Resolve for each thread
        for (Thread thread : orderedThreads) {
            String neededLock = waitingFor.get(thread);
            
            if (neededLock != null) {
                Thread previousHolder = heldBy. get(neededLock);
                
                // Transfer the lock
                if (previousHolder != null && previousHolder != thread) {
                    System.out.println(" Transferring lock '" + neededLock + "': " +
                                      previousHolder.getName() + " -> " + thread.getName());
                    
                    // Remove lock from previous holder's set
                    Set<String> prevHolderLocks = locksHeldByThread.get(previousHolder);
                    if (prevHolderLocks != null) {
                        prevHolderLocks.remove(neededLock);
                    }
                }
                
                // Give lock to the waiting thread
                heldBy.put(neededLock, thread);
                locksHeldByThread.computeIfAbsent(thread, k -> ConcurrentHashMap.newKeySet()).add(neededLock);
                
                // Thread is no longer waiting
                waitingFor.remove(thread);
            }
        }
        
        System. out.println("\n Deadlock resolved!  Threads can now continue.\n");
        System.out.println("============================================================\n");
        
        // Wake up all waiting threads
        monitorLock.notifyAll();
    }
}