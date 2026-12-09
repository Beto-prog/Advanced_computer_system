package com.acertainbookstore.client.tests;

import static org.junit.Assert.*;

import java.net.CacheRequest;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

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
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import com.acertainbookstore.utils.BookStoreException;



// list of tests for checking the single lock concurrency
public class ConcurrencyTest_2locks {

    private static final int NUM_OPERATIONS = 100000;
    private static final int NUM_SNAPSHOTS = 10000;
    private static final int INITIAL_COPIES = NUM_OPERATIONS;

    private static final int[] CATALOG = {1,2,3,4,5,6,7,8,9,10,11,12};
    private static final Set<Integer> ISBNS = Set.of(1, 2, 3);

    private static final Set<Integer> EXP_DEADLOCK1 = new LinkedHashSet<>(Arrays.asList(1, 2, 3));
    private static final Set<Integer> EXP_DEADLOCK2 = new LinkedHashSet<>(Arrays.asList(3, 2, 1));



    private static StockManager storeManager;
    private static BookStore client;

    @BeforeClass
    public static void setUpBeforeClass() {
        SingleLockConcurrentCertainBookStore store = new SingleLockConcurrentCertainBookStore();
        storeManager = store;
        client = store;
    }

    @Before
    public void setUp() throws BookStoreException {
        storeManager.removeAllBooks();

        Set<StockBook> books = new HashSet<>();

        for (int isbn : CATALOG)
        {
            books.add(new ImmutableStockBook(isbn, "Book " + isbn, "A", 1.0f, INITIAL_COPIES, 0, 0, 0, false));
        }

        storeManager.addBooks(books);
    }

    @After
    public void tearDown() throws BookStoreException {
        storeManager.removeAllBooks();
    }

    private Set<BookCopy> getCopies(Set<Integer> isbns) {
        Set<BookCopy> copies = new HashSet<>();

        for (int isbn : isbns) {
            copies.add(new BookCopy(isbn, 1));
        }

        return copies;
    }


    // Test 1: concurrent purchases and restocking
    @Test
    public void test1() throws Exception {

        AtomicReference<Throwable> error = new AtomicReference<>();

        Thread c1 = new Thread(() -> {
            try {
                for (int i = 0; i < NUM_OPERATIONS; i++) {
                    client.buyBooks(getCopies(ISBNS));
                }
            } catch (Throwable e) {
                error.set(e);
            }
        });

        Thread c2 = new Thread(() -> {
            try {
                for (int i = 0; i < NUM_OPERATIONS; i++) {
                    storeManager.addCopies(getCopies(ISBNS));
                }
            } catch (Throwable e) {
                error.set(e);
            }
        });

        c1.start();
        c2.start();

        c1.join();
        c2.join();

        if (error.get() != null) {
            throw new AssertionError(error.get());
        }

        // Stock should be the same as before the operations
        List<StockBook> books = storeManager.getBooks();

        assertEquals(CATALOG.length, books.size());

        for (StockBook book : books) {
            assertEquals(INITIAL_COPIES, book.getNumCopies());
        }
    }







    // Test 2: consistency of snapshots during concurrent writes
    @Test
    public void test2() throws Exception {

        AtomicBoolean done = new AtomicBoolean(false);
        AtomicReference<Throwable> error = new AtomicReference<>();

        Thread c1 = new Thread(() -> {
            try {
                while (!done.get()) {
                    client.buyBooks(getCopies(ISBNS));
                    storeManager.addCopies(getCopies(ISBNS));
                }
            } catch (Throwable e) {
                error.set(e);
            }
        });

        Thread c2 = new Thread(() -> {
            try {
                for (int i = 0; i < NUM_SNAPSHOTS; i++) {

                    List<StockBook> books = storeManager.getBooks();
                    assertEquals(CATALOG.length, books.size());
                    List<StockBook> selected = books.stream()
                            .filter(b -> ISBNS.contains(b.getISBN()))
                            .collect(Collectors.toList());
                    assertEquals(ISBNS.size(), selected.size());

                    int copies = selected.get(0).getNumCopies();
                    assertTrue(copies == INITIAL_COPIES ||
                            copies == INITIAL_COPIES - 1);

                    for (StockBook book : selected)
                    {
                        assertEquals(copies, book.getNumCopies());
                    }
                }

            } catch (Throwable e) {
                error.set(e);
            } finally {
                done.set(true);
            }
        });

        c1.start();
        c2.start();

        c2.join();
        c1.join();

        if (error.get() != null) {
            throw new AssertionError(error.get());
        }
    }


    // Test 3: Checks that only one client succeeds when two clients
// concurrently try to purchase the last available copies.
    @Test
    public void test3() throws Exception {

        Set<BookCopy> copies = new HashSet<>();

        for (int isbn : ISBNS) {
            copies.add(new BookCopy(isbn, INITIAL_COPIES - 1));
        }

        client.buyBooks(copies);

        AtomicInteger success = new AtomicInteger(0);
        AtomicInteger failed = new AtomicInteger(0);

        Runnable buy = () -> {
            try {
                client.buyBooks(getCopies(ISBNS));
                success.incrementAndGet();
            } catch (BookStoreException e) {
                failed.incrementAndGet();
            }
        };

        Thread c1 = new Thread(buy);
        Thread c2 = new Thread(buy);

        c1.start();
        c2.start();

        c1.join();
        c2.join();

        assertEquals(1, success.get());
        assertEquals(1, failed.get());

        for (StockBook book : storeManager.getBooks()) {
            if (ISBNS.contains(book.getISBN())) {
                assertEquals(0, book.getNumCopies());
            } else {
                assertEquals(INITIAL_COPIES, book.getNumCopies());
            }
        }
    }






    // Test 4: Checks that two concurrent insertions of a book
// with the same ISBN cannot both succeed.
    @Test
    public void test4() throws Exception {

        Set<StockBook> books = new HashSet<>();

        books.add(new ImmutableStockBook(
                13, "Book 13", "A", 1.0f, INITIAL_COPIES,
                0, 0, 0, false));

        AtomicInteger success = new AtomicInteger(0);
        AtomicInteger failed = new AtomicInteger(0);

        Runnable add = () -> {
            try {
                storeManager.addBooks(books);
                success.incrementAndGet();
            } catch (BookStoreException e) {
                failed.incrementAndGet();
            }
        };

        Thread c1 = new Thread(add);
        Thread c2 = new Thread(add);

        c1.start();
        c2.start();

        c1.join();
        c2.join();

        assertEquals(1, success.get());
        assertEquals(1, failed.get());

        assertEquals(CATALOG.length + 1,
                storeManager.getBooks().size());
    }




// Test 5: Checks that getBooks returns either a complete
// or an empty catalog during concurrent insertions and removals.

    @Test
    public void test5() throws Exception {

        AtomicBoolean done = new AtomicBoolean(false);
        AtomicReference<Throwable> error = new AtomicReference<>();

        Set<StockBook> catalog =
                new HashSet<>(storeManager.getBooks());

        Set<Integer> expected = Arrays.stream(CATALOG)
                .boxed()
                .collect(Collectors.toSet());

        Thread c1 = new Thread(() -> {
            try {
                while (!done.get()) {
                    storeManager.removeAllBooks();
                    storeManager.addBooks(catalog);
                }
            } catch (Throwable e) {
                error.set(e);
            }
        });

        Thread c2 = new Thread(() -> {
            try {
                for (int i = 0; i < NUM_SNAPSHOTS; i++) {

                    List<StockBook> books = storeManager.getBooks();

                    Set<Integer> isbns = books.stream()
                            .map(StockBook::getISBN)
                            .collect(Collectors.toSet());

                    assertTrue(books.isEmpty() ||
                            (books.size() == CATALOG.length &&
                                    isbns.equals(expected)));
                }
            } catch (Throwable e) {
                error.set(e);
            } finally {
                done.set(true);
            }
        });

        c1.start();
        c2.start();

        c2.join();
        c1.join();

        if (error.get() != null) {
            throw new AssertionError(error.get());
        }
    }


    // Test 6: Checks that the lock is correctly released after
// an exception, allowing other clients to access the bookstore.
    @Test(timeout = 10000)
    public void test6() throws Exception {

        SingleLockConcurrentCertainBookStore store =
                new SingleLockConcurrentCertainBookStore();

        AtomicReference<Throwable> error = new AtomicReference<>();
        CountDownLatch failed = new CountDownLatch(1);

        Thread c1 = new Thread(() -> {
            try {
                // The store is empty
                store.buyBooks(getCopies(ISBNS));

                fail("The purchase should have failed");

            } catch (BookStoreException e) {
                // Expected exception
            } catch (Throwable e) {
                error.set(e);
            } finally {
                failed.countDown();
            }
        });

        Thread c2 = new Thread(() -> {
            try {
                failed.await();

                Set<StockBook> books = new HashSet<>();

                books.add(new ImmutableStockBook(
                        1, "Book 1", "A", 1.0f, INITIAL_COPIES,
                        0, 0, 0, false));

                store.addBooks(books);

                assertEquals(1, store.getBooks().size());

            } catch (Throwable e) {
                error.set(e);
            }
        });

        c1.setDaemon(true);
        c2.setDaemon(true);

        c1.start();
        c2.start();

        c1.join();
        c2.join();

        if (error.get() != null) {
            throw new AssertionError(error.get());
        }
    }



    // Check the deadlock  1,2,3    3,2,1
    @Test
    public void test2conc() throws Exception {

        AtomicReference<Throwable> error = new AtomicReference<>();
        CountDownLatch start = new CountDownLatch(1);

        Thread c1 = new Thread(() -> {
            try {
                start.await();

                for (int i = 0; i < NUM_OPERATIONS; i++)
                {
                    client.buyBooks(getCopies(EXP_DEADLOCK1));
                }
            } catch (Throwable e) {
                error.set(e);
            }
        });

        Thread c2 = new Thread(() -> {
            try {
                start.await();

                for (int i = 0; i < NUM_OPERATIONS; i++)
                {
                    storeManager.addCopies(getCopies(EXP_DEADLOCK2));
                }
            } catch (Throwable e) {
                error.set(e);
            }
        });

        c1.setDaemon(true);
        c2.setDaemon(true);
        c1.start();
        c2.start();
        start.countDown();

        c1.join(10000);
        c2.join(10000);
        assertFalse("C1 blocked: possible deadlock", c1.isAlive());
        assertFalse("C2 blocked: possible deadlock", c2.isAlive());

        if (error.get() != null)
        {
            throw new AssertionError(error.get());
        }

        for (StockBook book : storeManager.getBooks())
        {
            assertEquals(INITIAL_COPIES, book.getNumCopies());
        }
    }




    // Checks concurrent operations on disjoint sets of books.
    @Test
    public void test7() throws Exception {

        Set<Integer> s1 = Set.of(1, 2, 3);
        Set<Integer> s2 = Set.of(4, 5, 6);

        AtomicReference<Throwable> error = new AtomicReference<>();

        Thread c1 = new Thread(() -> {
            try {
                for (int i = 0; i < NUM_OPERATIONS; i++) {
                    client.buyBooks(getCopies(s1));
                }
            } catch (Throwable e) {
                error.set(e);
            }
        });

        Thread c2 = new Thread(() -> {
            try {
                for (int i = 0; i < NUM_OPERATIONS; i++) {
                    storeManager.addCopies(getCopies(s2));
                }
            } catch (Throwable e) {
                error.set(e);
            }
        });

        c1.start();
        c2.start();

        c1.join();
        c2.join();

        if (error.get() != null) {
            throw new AssertionError(error.get());
        }

        for (StockBook book : storeManager.getBooks()) {

            if (s1.contains(book.getISBN())) {
                assertEquals(0, book.getNumCopies());

            } else if (s2.contains(book.getISBN())) {
                assertEquals(INITIAL_COPIES + NUM_OPERATIONS,
                        book.getNumCopies());

            } else {
                assertEquals(INITIAL_COPIES, book.getNumCopies());
            }
        }
    }




    // Checks concurrent operations on partially overlapping sets.
    @Test
    public void test8() throws Exception {

        Set<Integer> s1 = Set.of(1, 2, 3, 4);
        Set<Integer> s2 = Set.of(3, 4, 5, 6);

        AtomicReference<Throwable> error = new AtomicReference<>();

        Thread c1 = new Thread(() -> {
            try {
                for (int i = 0; i < NUM_OPERATIONS; i++) {
                    client.buyBooks(getCopies(s1));
                }
            } catch (Throwable e) {
                error.set(e);
            }
        });

        Thread c2 = new Thread(() -> {
            try {
                for (int i = 0; i < NUM_OPERATIONS; i++) {
                    storeManager.addCopies(getCopies(s2));
                }
            } catch (Throwable e) {
                error.set(e);
            }
        });

        c1.start();
        c2.start();

        c1.join();
        c2.join();

        if (error.get() != null) {
            throw new AssertionError(error.get());
        }

        for (StockBook book : storeManager.getBooks()) {

            int expected = INITIAL_COPIES;

            if (s1.contains(book.getISBN())) {
                expected -= NUM_OPERATIONS;
            }

            if (s2.contains(book.getISBN())) {
                expected += NUM_OPERATIONS;
            }

            assertEquals(expected, book.getNumCopies());
        }
    }








    // Checks coordination between catalog locks and individual book locks.
    @Test
    public void test9() throws Exception {

        AtomicBoolean done = new AtomicBoolean(false);
        AtomicReference<Throwable> error = new AtomicReference<>();

        Set<StockBook> catalog =
                new HashSet<>(storeManager.getBooks());

        Thread c1 = new Thread(() -> {
            try {
                while (!done.get()) {
                    try {
                        client.buyBooks(getCopies(ISBNS));
                    } catch (BookStoreException e) {
                        // The books may not be available.
                    }
                }
            } catch (Throwable e) {
                error.set(e);
            }
        });

        Thread c2 = new Thread(() -> {
            try {
                for (int i = 0; i < NUM_SNAPSHOTS; i++) {

                    storeManager.removeAllBooks();
                    storeManager.addBooks(catalog);

                    List<StockBook> books = storeManager.getBooks();

                    assertEquals(CATALOG.length, books.size());

                    List<StockBook> selected = books.stream()
                            .filter(b -> ISBNS.contains(b.getISBN()))
                            .collect(Collectors.toList());

                    assertEquals(ISBNS.size(), selected.size());

                    int copies = selected.get(0).getNumCopies();

                    assertTrue(copies >= 0 &&
                            copies <= INITIAL_COPIES);

                    for (StockBook book : selected) {
                        assertEquals(copies, book.getNumCopies());
                    }
                }

            } catch (Throwable e) {
                error.set(e);
            } finally {
                done.set(true);
            }
        });

        c1.start();
        c2.start();

        c2.join();
        c1.join();

        if (error.get() != null) {
            throw new AssertionError(error.get());
        }
    }
}