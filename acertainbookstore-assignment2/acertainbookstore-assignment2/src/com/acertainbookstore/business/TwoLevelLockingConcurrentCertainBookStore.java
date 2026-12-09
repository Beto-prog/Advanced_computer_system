package com.acertainbookstore.business;

import java.util.*;
import java.util.stream.Collectors;

import com.acertainbookstore.interfaces.BookStore;
import com.acertainbookstore.interfaces.StockManager;
import com.acertainbookstore.utils.BookStoreConstants;
import com.acertainbookstore.utils.BookStoreException;
import com.acertainbookstore.utils.BookStoreUtility;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.Collection;
import java.util.TreeSet;
import java.util.concurrent.locks.Lock;

/** {@link TwoLevelLockingConcurrentCertainBookStore} implements the {@link BookStore} and
 * {@link StockManager} functionalities.
 *
 * @see BookStore
 * @see StockManager
 */
public class TwoLevelLockingConcurrentCertainBookStore implements BookStore, StockManager {

	/**
	 * The mapping of books from ISBN to {@link BookStoreBook}.
	 */

	/*
	 Now ReadWriteLock has a different meaning. You take write only if you want to make an operation that change the set
	 of book, in this case :  addBook, removeBook, RemoveAllBook
	 */
	private Map<Integer, BookStoreBook> bookMap = null;
	private final ReadWriteLock Globallock = new ReentrantReadWriteLock();	//global_lock
	private final Map<Integer, ReadWriteLock> bookLocks = new HashMap<>(); // singe lock for every book
	/**
	 * Instantiates a new {@link CertainBookStore}.
	 */
	public TwoLevelLockingConcurrentCertainBookStore() {
		// Constructors are not synchronized
		bookMap = new HashMap<>();

	}

	private void validate(StockBook book) throws BookStoreException {
		int isbn = book.getISBN();
		String bookTitle = book.getTitle();
		String bookAuthor = book.getAuthor();
		int noCopies = book.getNumCopies();
		float bookPrice = book.getPrice();

		if (BookStoreUtility.isInvalidISBN(isbn)) { // Check if the book has valid ISBN
			throw new BookStoreException(BookStoreConstants.ISBN + isbn + BookStoreConstants.INVALID);
		}

		if (BookStoreUtility.isEmpty(bookTitle)) { // Check if the book has valid title
			throw new BookStoreException(BookStoreConstants.BOOK + book.toString() + BookStoreConstants.INVALID);
		}

		if (BookStoreUtility.isEmpty(bookAuthor)) { // Check if the book has valid author
			throw new BookStoreException(BookStoreConstants.BOOK + book.toString() + BookStoreConstants.INVALID);
		}

		if (BookStoreUtility.isInvalidNoCopies(noCopies)) { // Check if the book has at least one copy
			throw new BookStoreException(BookStoreConstants.BOOK + book.toString() + BookStoreConstants.INVALID);
		}

		if (bookPrice < 0.0) { // Check if the price of the book is valid
			throw new BookStoreException(BookStoreConstants.BOOK + book.toString() + BookStoreConstants.INVALID);
		}

		if (bookMap.containsKey(isbn)) {// Check if the book is not in stock
			throw new BookStoreException(BookStoreConstants.ISBN + isbn + BookStoreConstants.DUPLICATED);
		}
	}

	private void validate(BookCopy bookCopy) throws BookStoreException {
		int isbn = bookCopy.getISBN();
		int numCopies = bookCopy.getNumCopies();

		validateISBNInStock(isbn); // Check if the book has valid ISBN and in stock

		if (BookStoreUtility.isInvalidNoCopies(numCopies)) { // Check if the number of the book copy is larger than zero
			throw new BookStoreException(BookStoreConstants.NUM_COPIES + numCopies + BookStoreConstants.INVALID);
		}
	}

	private void validate(BookEditorPick editorPickArg) throws BookStoreException {
		int isbn = editorPickArg.getISBN();
		validateISBNInStock(isbn); // Check if the book has valid ISBN and in stock
	}

	private void validateISBNInStock(Integer ISBN) throws BookStoreException {
		if (BookStoreUtility.isInvalidISBN(ISBN)) { // Check if the book has valid ISBN
			throw new BookStoreException(BookStoreConstants.ISBN + ISBN + BookStoreConstants.INVALID);
		}
		if (!bookMap.containsKey(ISBN)) {// Check if the book is in stock
			throw new BookStoreException(BookStoreConstants.ISBN + ISBN + BookStoreConstants.NOT_AVAILABLE);
		}
	}


	/*
	 * (non-Javadoc)
	 *
	 * @see
	 * com.acertainbookstore.interfaces.StockManager#addBooks(java.util.Set)
	 */
	public void addBooks(Set<StockBook> bookSet) throws BookStoreException {
		Globallock.writeLock().lock();		//nobody else can make any operation while this is working
		try {

			if (bookSet == null) {
				throw new BookStoreException(BookStoreConstants.NULL_INPUT);
			}

			// Check if all are there
			for (StockBook book : bookSet) {
				validate(book);
			}

			for (StockBook book : bookSet) {
				int isbn = book.getISBN();
				bookMap.put(isbn, new BookStoreBook(book));
				bookLocks.put(isbn,new ReentrantReadWriteLock());	// add lock for every new book
			}
		} finally {
			Globallock.writeLock().unlock();
		}
	}

	/*
	 * (non-Javadoc)
	 *
	 * @see
	 * com.acertainbookstore.interfaces.StockManager#addCopies(java.util.Set)
	 */
	public void addCopies(Set<BookCopy> bookCopiesSet) throws BookStoreException {
		Globallock.readLock().lock();		//we want to modify one single book, so we don't block all the other operation
		List<Lock> taken_locks = new ArrayList<>();
		try {
			int isbn;
			int numCopies;

			if (bookCopiesSet == null) {
				throw new BookStoreException(BookStoreConstants.NULL_INPUT);
			}

			for (BookCopy bookCopy : bookCopiesSet) {
				validate(bookCopy);
			}



			List<Integer> isbns = new ArrayList<>();
			for (BookCopy bookCopy : bookCopiesSet) {
				isbns.add(bookCopy.getISBN());
			}
			taken_locks = lockAll(isbns, true);



			BookStoreBook book;

			// Update the number of copies
			for (BookCopy bookCopy : bookCopiesSet) {
				isbn = bookCopy.getISBN();
				numCopies = bookCopy.getNumCopies();
				book = bookMap.get(isbn);
				book.addCopies(numCopies);
			}

		} finally {
			unlockAll(taken_locks);
			Globallock.readLock().unlock();
		}
	}

	/*
	 * (non-Javadoc)
	 *
	 * @see com.acertainbookstore.interfaces.StockManager#getBooks()
	 */
	public List<StockBook> getBooks() {

		List<Lock> taken_locks = new ArrayList<>();
		Globallock.readLock().lock();
		try {

			taken_locks = lockAll(bookMap.keySet(), false);
			Collection<BookStoreBook> bookMapValues = bookMap.values();

			return bookMapValues.stream()
					.map(book -> book.immutableStockBook())
					.collect(Collectors.toList());
		} finally {
			unlockAll(taken_locks);
			Globallock.readLock().unlock();
		}
	}

	/*
	 * (non-Javadoc)
	 *
	 * @see
	 * com.acertainbookstore.interfaces.StockManager#updateEditorPicks(java.util
	 * .Set)
	 */
	public void updateEditorPicks(Set<BookEditorPick> editorPicks) throws BookStoreException {
		// Check that all ISBNs that we add/remove are there first.
		Globallock.readLock().lock();
		List<Lock> taken_locks = new ArrayList<>();
		try {


			if (editorPicks == null) {
				throw new BookStoreException(BookStoreConstants.NULL_INPUT);
			}

			int isbnValue;

			for (BookEditorPick editorPickArg : editorPicks) {
				validate(editorPickArg);
			}

			List<Integer> isbns = new ArrayList<>();
			for (BookEditorPick bookCopy : editorPicks) {
				isbns.add(bookCopy.getISBN());
			}
			taken_locks = lockAll(isbns, true);



			for (BookEditorPick editorPickArg : editorPicks) {
				bookMap.get(editorPickArg.getISBN()).setEditorPick(editorPickArg.isEditorPick());
			}
		} finally {
			unlockAll(taken_locks);
			Globallock.readLock().unlock();
		}
	}

	/*
	 * (non-Javadoc)
	 *
	 * @see com.acertainbookstore.interfaces.BookStore#buyBooks(java.util.Set)
	 */
	public void buyBooks(Set<BookCopy> bookCopiesToBuy) throws BookStoreException {
		Globallock.readLock().lock();
		List<Lock> taken_locks = new ArrayList<>();

		try {


			if (bookCopiesToBuy == null) {
				throw new BookStoreException(BookStoreConstants.NULL_INPUT);
			}

			// Check that all ISBNs that we buy are there first.
			int isbn;
			BookStoreBook book;
			Boolean saleMiss = false;

			Map<Integer, Integer> salesMisses = new HashMap<>();


			//here I had to change to logic, we need to validate evrything before taking hte lock
			for (BookCopy bookCopyToBuy : bookCopiesToBuy) {
				validate(bookCopyToBuy);
			}


			List<Integer> isbns = new ArrayList<>();
			for (BookCopy bookCopy : bookCopiesToBuy) {
				isbns.add(bookCopy.getISBN());
			}
			taken_locks = lockAll(isbns, true);


			for (BookCopy bookCopyToBuy : bookCopiesToBuy) {
				isbn = bookCopyToBuy.getISBN();

				book = bookMap.get(isbn);

				if (!book.areCopiesInStore(bookCopyToBuy.getNumCopies())) {
					// If we cannot sell the copies of the book, it is a miss.
					salesMisses.put(isbn, bookCopyToBuy.getNumCopies() - book.getNumCopies());
					saleMiss = true;
				}
			}

			// We throw exception now since we want to see how many books in the
			// order incurred misses which is used by books in demand
			if (saleMiss) {
				for (Map.Entry<Integer, Integer> saleMissEntry : salesMisses.entrySet()) {
					book = bookMap.get(saleMissEntry.getKey());
					book.addSaleMiss(saleMissEntry.getValue());
				}
				throw new BookStoreException(BookStoreConstants.BOOK + BookStoreConstants.NOT_AVAILABLE);
			}

			// Then make the purchase.
			for (BookCopy bookCopyToBuy : bookCopiesToBuy) {
				book = bookMap.get(bookCopyToBuy.getISBN());
				book.buyCopies(bookCopyToBuy.getNumCopies());
			}
		} finally {
			unlockAll(taken_locks);
			Globallock.readLock().unlock();
		}
	}

	/*
	 * (non-Javadoc)
	 *
	 * @see
	 * com.acertainbookstore.interfaces.StockManager#getBooksByISBN(java.util.
	 * Set)
	 */
	public List<StockBook> getBooksByISBN(Set<Integer> isbnSet) throws BookStoreException {
		Globallock.readLock().lock();
		List<Lock> taken_locks = new ArrayList<>();
		try {


			if (isbnSet == null) {
				throw new BookStoreException(BookStoreConstants.NULL_INPUT);
			}

			for (Integer ISBN : isbnSet) {
				validateISBNInStock(ISBN);
			}
			taken_locks = lockAll(isbnSet, false);
			return isbnSet.stream()
					.map(isbn -> bookMap.get(isbn).immutableStockBook())
					.collect(Collectors.toList());
		} finally {
			unlockAll(taken_locks);
			Globallock.readLock().unlock();
		}
	}

	/*
	 * (non-Javadoc)
	 *
	 * @see com.acertainbookstore.interfaces.BookStore#getBooks(java.util.Set)
	 */
	public List<Book> getBooks(Set<Integer> isbnSet) throws BookStoreException {
		Globallock.readLock().lock();
		List<Lock> taken_locks = new ArrayList<>();
		try {


			if (isbnSet == null) {
				throw new BookStoreException(BookStoreConstants.NULL_INPUT);
			}

			// Check that all ISBNs that we rate are there to start with.
			for (Integer ISBN : isbnSet) {
				validateISBNInStock(ISBN);
			}

			taken_locks =lockAll(isbnSet,false);
			return isbnSet.stream()
					.map(isbn -> bookMap.get(isbn).immutableBook())
					.collect(Collectors.toList());
		} finally {
			unlockAll(taken_locks);
			Globallock.readLock().unlock();
		}
	}

	/*
	 * (non-Javadoc)
	 *
	 * @see com.acertainbookstore.interfaces.BookStore#getEditorPicks(int)
	 */
	public List<Book> getEditorPicks(int numBooks) throws BookStoreException {
		Globallock.readLock().lock();
		List<Lock> taken_locks = new ArrayList<>();
		try {


			if (numBooks < 0) {
				throw new BookStoreException("numBooks = " + numBooks + ", but it must be positive");
			}
			taken_locks = lockAll(bookMap.keySet(),false);//not best approach but don't want to lock only the single book
			List<BookStoreBook> listAllEditorPicks = bookMap.entrySet().stream()
					.map(pair -> pair.getValue())
					.filter(book -> book.isEditorPick())
					.collect(Collectors.toList());

			// Find numBooks random indices of books that will be picked.
			Random rand = new Random();
			Set<Integer> tobePicked = new HashSet<>();
			int rangePicks = listAllEditorPicks.size();

			if (rangePicks <= numBooks) {

				// We need to add all books.
				for (int i = 0; i < listAllEditorPicks.size(); i++) {
					tobePicked.add(i);
				}
			} else {

				// We need to pick randomly the books that need to be returned.
				int randNum;

				while (tobePicked.size() < numBooks) {
					randNum = rand.nextInt(rangePicks);
					tobePicked.add(randNum);
				}
			}

			// Return all the books by the randomly chosen indices.
			return tobePicked.stream()
					.map(index -> listAllEditorPicks.get(index).immutableBook())
					.collect(Collectors.toList());
		} finally {
			unlockAll(taken_locks);
			Globallock.readLock().unlock();
		}
	}

	/*
	 * (non-Javadoc)
	 *
	 * @see com.acertainbookstore.interfaces.BookStore#getTopRatedBooks(int)
	 */
	@Override
	public List<Book> getTopRatedBooks(int numBooks) throws BookStoreException {
		throw new BookStoreException();
	}

	/*
	 * (non-Javadoc)
	 *
	 * @see com.acertainbookstore.interfaces.StockManager#getBooksInDemand()
	 */
	@Override
	public List<StockBook> getBooksInDemand() throws BookStoreException {
		throw new BookStoreException();
	}

	/*
	 * (non-Javadoc)
	 *
	 * @see com.acertainbookstore.interfaces.BookStore#rateBooks(java.util.Set)
	 */
	@Override
	public void rateBooks(Set<BookRating> bookRating) throws BookStoreException {
		throw new BookStoreException();
	}

	/*
	 * (non-Javadoc)
	 *
	 * @see com.acertainbookstore.interfaces.StockManager#removeAllBooks()
	 */
	public void removeAllBooks() throws BookStoreException {
		Globallock.writeLock().lock();
		try {
			bookMap.clear();
			bookLocks.clear();
		} finally {
			Globallock.writeLock().unlock();
		}

	}

	/*
	 * (non-Javadoc)
	 *
	 * @see
	 * com.acertainbookstore.interfaces.StockManager#removeBooks(java.util.Set)
	 */
	public void removeBooks(Set<Integer> isbnSet) throws BookStoreException {
		Globallock.writeLock().lock();
		try {


			if (isbnSet == null) {
				throw new BookStoreException(BookStoreConstants.NULL_INPUT);
			}

			for (Integer ISBN : isbnSet) {
				if (BookStoreUtility.isInvalidISBN(ISBN)) {
					throw new BookStoreException(BookStoreConstants.ISBN + ISBN + BookStoreConstants.INVALID);
				}

				if (!bookMap.containsKey(ISBN)) {
					throw new BookStoreException(BookStoreConstants.ISBN + ISBN + BookStoreConstants.NOT_AVAILABLE);
				}
			}

			for (int isbn : isbnSet) {
				bookMap.remove(isbn);
				bookLocks.remove(isbn);
			}

		} finally {
			Globallock.writeLock().unlock();
		}
	}




	/** Retrun BookSet sorted by ibn, used to avoid deadlocks */
	private Set<BookCopy> sortByIsbn(Set<BookCopy> bookCopiesSet) {
		List<BookCopy> sorted = new ArrayList<>(bookCopiesSet);
		sorted.sort(Comparator.comparingInt(BookCopy::getISBN));
		return new LinkedHashSet<>(sorted);
	}



	/* This is the main function that lock all the book. It is called when */



	/**
	 * Help function that allow you to lock all the book you need to operate
	 */
	private List<Lock> lockAll(Collection<Integer> isbns, boolean write) {
		List<Lock> held = new ArrayList<>();
		try {
			for (int isbn : new TreeSet<>(isbns))
			{ // sorted + no duplicates ()
				ReadWriteLock readwrite = bookLocks.get(isbn);
				Lock lock;
				if 	(write)
				{
					lock = readwrite.writeLock();
				}
				else
				{
					lock = readwrite.readLock();
				}
				lock.lock();
				held.add(lock);
			}
		}
		catch (RuntimeException e) {
			unlockAll(held); // for safety
			throw e;
		}
		return held;
	}

	/** Releases the locks taken by lockAll. */
	private void unlockAll(List<Lock> held) {
		for (Lock lock : held) {
			lock.unlock();
		}
	}

}
