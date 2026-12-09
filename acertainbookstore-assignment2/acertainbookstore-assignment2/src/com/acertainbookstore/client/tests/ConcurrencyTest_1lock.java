package com.acertainbookstore.client.tests;

import static org.junit.Assert.*;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.acertainbookstore.business.BookCopy;
import com.acertainbookstore.business.ImmutableStockBook;
import com.acertainbookstore.business.SingleLockConcurrentCertainBookStore;
import com.acertainbookstore.business.StockBook;
import com.acertainbookstore.interfaces.BookStore;
import com.acertainbookstore.interfaces.StockManager;
import com.acertainbookstore.utils.BookStoreException;

// list of tests for checking the single lock concurrency
public class ConcurrencyTest_1lock {

    // Test 1: number of buyBooks / addCopies calls per client.
    private static final int NUM_OPERATIONS = 100000;

    // Test 2: number of getBooks snapshots taken by C2.
    private static final int NUM_SNAPSHOTS = 10000;

    // The set of books S (e.g. a trilogy).
    private static final int[] ISBNS = { 1001, 1002, 1003 };

    // Copies of each book in S bought / replenished in one call.
    private static final int COPIES_PER_OP = 1;

    // Initial copies: enough so that buyBooks can never fail in Test 1.
    private static final int INITIAL_COPIES = NUM_OPERATIONS * COPIES_PER_OP;

    private static StockManager storeManager;
    private static BookStore client;

    @BeforeClass
    public static void setUpBeforeClass() {
        SingleLockConcurrentCertainBookStore store = new SingleLockConcurrentCertainBookStore();
        storeManager = store;
        client = store;
    }

    // Before EACH test: empty store + the books of S with INITIAL_COPIES. 
    @Before
    public void setUp() throws BookStoreException {
        storeManager.removeAllBooks();
        Set<StockBook> books = new HashSet<>();
        for (int isbn : ISBNS) {
            books.add(new ImmutableStockBook(isbn, "Book " + isbn, "Author", 10.0f,
                    INITIAL_COPIES, 0, 0, 0, false));
        }
        storeManager.addBooks(books);
    }

    @After
    public void tearDown() throws BookStoreException {
        storeManager.removeAllBooks();
    }

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    @FunctionalInterface
    private interface ClientTask {
        void run() throws Exception;
    }


    private static Thread clientThread(ClientTask task, AtomicReference<Throwable> error) {
        return new Thread(() -> {
            try {
                task.run();
            } catch (Throwable t) {
                error.compareAndSet(null, t);
            }
        });
    }

    private static void rethrowIfError(AtomicReference<Throwable> error) {
        if (error.get() != null) {
            throw new AssertionError("Error in client thread: " + error.get(), error.get());
        }
    }

    private static Set<BookCopy> copiesOfS() {
        Set<BookCopy> copies = new HashSet<>();
        for (int isbn : ISBNS) {
            copies.add(new BookCopy(isbn, COPIES_PER_OP));
        }
        return copies;
    }

    private static Set<Integer> isbnsOfS() {
        Set<Integer> isbns = new HashSet<>();
        for (int isbn : ISBNS) {
            isbns.add(isbn);
        }
        return isbns;
    }

    private static Map<Integer, Integer> copiesInStock() throws BookStoreException {
        Map<Integer, Integer> result = new HashMap<>();
        for (StockBook book : storeManager.getBooksByISBN(isbnsOfS())) {
            result.put(book.getISBN(), book.getNumCopies());
        }
        return result;
    }

    // test 1
    @Test
    public void testConcurrentBuyAndAddCopies() throws Exception {
        AtomicReference<Throwable> error = new AtomicReference<>();

        Thread c1 = clientThread(() -> {
            for (int i = 0; i < NUM_OPERATIONS; i++) {
                client.buyBooks(copiesOfS());
            }
        }, error);

        Thread c2 = clientThread(() -> {
            for (int i = 0; i < NUM_OPERATIONS; i++) {
                storeManager.addCopies(copiesOfS());
            }
        }, error);

        c1.start();
        c2.start();
        c1.join();
        c2.join();

        rethrowIfError(error);

        Map<Integer, Integer> finalCopies = copiesInStock();
        for (int isbn : ISBNS) {
            assertEquals("Wrong final stock for ISBN " + isbn,
                    INITIAL_COPIES, (int) finalCopies.get(isbn));
        }
    }


    // test 2
    @Test
    public void testConsistentSnapshots() throws Exception {
        AtomicReference<Throwable> error = new AtomicReference<>();
        AtomicBoolean done = new AtomicBoolean(false);

        final int replenished = INITIAL_COPIES;
        final int bought = INITIAL_COPIES - COPIES_PER_OP;

        Thread c1 = clientThread(() -> {
            while (!done.get()) {
                client.buyBooks(copiesOfS());
                storeManager.addCopies(copiesOfS());
            }
        }, error);

        Thread c2 = clientThread(() -> {
            try {
                for (int i = 0; i < NUM_SNAPSHOTS; i++) {
                    Map<Integer, Integer> snapshot = copiesInStock();

                    int first = snapshot.get(ISBNS[0]);
                    assertTrue("Unexpected value " + first + " in snapshot " + snapshot,
                            first == bought || first == replenished);

                    for (int isbn : ISBNS) {
                        assertEquals("Inconsistent snapshot " + snapshot,
                                first, (int) snapshot.get(isbn));
                    }
                }
            } finally {
                done.set(true);
            }
        }, error);

        c1.start();
        c2.start();
        c2.join();
        c1.join();

        rethrowIfError(error);
    }
}