/**
 * DeadlockDemo - Demonstrates deadlock detection and recovery
 * 
 * This program creates a classic deadlock scenario with 3 threads
 * and 3 locks, then shows how the LockManager detects and resolves it.
 * 
 * Deadlock Scenario:
 * 
 *   Thread-1: Holds A, Wants B
 *   Thread-2: Holds B, Wants C
 *   Thread-3: Holds C, Wants A
 * 
 *   This creates a circular wait:
 *   Thread-1 -> Thread-2 -> Thread-3 -> Thread-1
 *   
 *        ┌──────────────────────────────┐
 *        │                              │
 *        ▼                              │
 *   Thread-1 ──(wants B)──> Thread-2    │
 *        │                      │       │
 *   (holds A)              (holds B)    │
 *                               │       │
 *                          (wants C)    │
 *                               │       │
 *                               ▼       │
 *                          Thread-3     │
 *                               │       │
 *                          (holds C)    │
 *                               │       │
 *                          (wants A)────┘
 */
public class DeadlockDemo {
    
    public static void main(String[] args) throws InterruptedException {
        
        // Print header
        System.out.println("╔══════════════════════════════════════════════════════════╗");
        System.out.println("║       Operating Systems - Project 4                      ║");
        System.out. println("║       Deadlock Detection and Recovery                    ║");
        System.out.println("╚══════════════════════════════════════════════════════════╝\n");
        
        // ============================================================
        // STEP 1: Create the LockManager
        // ============================================================
        // This starts the background deadlock detector thread
        LockManager lockManager = new LockManager();
        
        // ============================================================
        // STEP 2: Create the shared locks
        // ============================================================
        // We create 3 locks that will be shared among our 3 threads
        lockManager.createLock("A");
        lockManager.createLock("B");
        lockManager.createLock("C");
        
        System.out.println(); // Empty line for readability
        
        // ============================================================
        // STEP 3: Create Thread-1
        // ============================================================
        // Thread-1 strategy: Get A first, then try to get B
        // This will cause deadlock because Thread-2 has B
        Thread thread1 = new Thread(() -> {
            try {
                System.out.println("[Thread-1] Starting...");
                
                // First, acquire lock A
                lockManager.acquireLock("A");
                
                // Sleep to allow other threads to acquire their first locks
                // This ensures all threads hold one lock before asking for another
                Thread.sleep(100);
                
                // Now try to acquire lock B
                // This will BLOCK because Thread-2 holds B
                lockManager.acquireLock("B");
                
                // If we reach here, deadlock was resolved! 
                System.out.println("[Thread-1] ✓ Successfully completed work with locks A and B!");
                
                // Release locks in reverse order
                lockManager.releaseLock("B");
                lockManager.releaseLock("A");
                
                System.out.println("[Thread-1] Finished.");
                
            } catch (InterruptedException e) {
                System.out.println("[Thread-1] Interrupted!");
                Thread.currentThread().interrupt();
            }
        }, "Thread-1");
        
        // ============================================================
        // STEP 4: Create Thread-2
        // ============================================================
        // Thread-2 strategy: Get B first, then try to get C
        // This will cause deadlock because Thread-3 has C
        Thread thread2 = new Thread(() -> {
            try {
                System.out. println("[Thread-2] Starting...");
                
                // First, acquire lock B
                lockManager.acquireLock("B");
                
                // Sleep to ensure synchronized deadlock
                Thread.sleep(100);
                
                // Now try to acquire lock C
                // This will BLOCK because Thread-3 holds C
                lockManager.acquireLock("C");
                
                // If we reach here, deadlock was resolved! 
                System.out. println("[Thread-2] ✓ Successfully completed work with locks B and C!");
                
                // Release locks in reverse order
                lockManager.releaseLock("C");
                lockManager.releaseLock("B");
                
                System.out.println("[Thread-2] Finished.");
                
            } catch (InterruptedException e) {
                System.out.println("[Thread-2] Interrupted!");
                Thread.currentThread(). interrupt();
            }
        }, "Thread-2");
        
        // ============================================================
        // STEP 5: Create Thread-3
        // ============================================================
        // Thread-3 strategy: Get C first, then try to get A
        // This COMPLETES the cycle because Thread-1 has A! 
        // 
        // Circular wait: 1->2->3->1
        Thread thread3 = new Thread(() -> {
            try {
                System. out.println("[Thread-3] Starting.. .");
                
                // First, acquire lock C
                lockManager.acquireLock("C");
                
                // Sleep to ensure synchronized deadlock
                Thread.sleep(100);
                
                // Now try to acquire lock A
                // This will BLOCK because Thread-1 holds A
                // This creates the CYCLE -> DEADLOCK! 
                lockManager. acquireLock("A");
                
                // If we reach here, deadlock was resolved!
                System.out.println("[Thread-3] ✓ Successfully completed work with locks C and A!");
                
                // Release locks in reverse order
                lockManager.releaseLock("A");
                lockManager.releaseLock("C");
                
                System.out.println("[Thread-3] Finished.");
                
            } catch (InterruptedException e) {
                System. out.println("[Thread-3] Interrupted!");
                Thread. currentThread().interrupt();
            }
        }, "Thread-3");
        
        // ============================================================
        // STEP 6: Start all threads
        // ============================================================
        System.out.println("Starting all threads...\n");
        
        // Start all threads almost simultaneously
        thread1.start();
        thread2.start();
        thread3. start();
        
        // ============================================================
        // STEP 7: Wait for all threads to complete
        // ============================================================
        // join() blocks until the thread finishes
        thread1.join();
        thread2.join();
        thread3. join();
        
        // ============================================================
        // STEP 8: Shutdown and print final message
        // ============================================================
        lockManager.shutdown();
        
        System.out. println("\n╔══════════════════════════════════════════════════════════╗");
        System.out.println("║       All threads completed successfully!                ║");
        System.out.println("║       Deadlock was detected and resolved!                ║");
        System.out.println("╚══════════════════════════════════════════════════════════╝");
    }
}