(ns muutos.pool-test
  (:require [clojure.test :refer [deftest is]]
            [cognitect.anomalies :as-alias anomalies]
            [matcher-combinators.test]
            [muutos.impl.connection :as connection]
            [muutos.impl.thread :as thread]
            [muutos.pool :as pool]
            [muutos.sql-client :as sql]
            [muutos.test.concurrency :refer [concurrently]]
            [muutos.test.tcp-crusher :as tcp-crusher])
  (:import (clojure.lang ExceptionInfo)
           (java.time Duration)
           (java.util ArrayList)
           (java.util.concurrent ArrayBlockingQueue BlockingQueue CountDownLatch Executors)
           (org.netcrusher.tcp TcpCrusher)))

(set! *warn-on-reflection* true)

(defmacro ^:private unwrap-ex
  "Given a body that throws a java.lang.Exception with a cause, throw the cause
  exception."
  [& body]
  `(try
     (do ~@body)
     (catch Exception ex#
       (throw (ex-cause ex#)))))

(deftest borrow-available
  (with-open [pool (pool/fill :capacity 10)
              pg (pool/borrow pool)]
    (is (= [{"n" 42}] (sql/eq pg ["SELECT $1 AS n" 42])))))

(deftest borrow-wait
  (with-open [executor (Executors/newFixedThreadPool 2)
              ;; Make a pool with a single available connection.
              pool (pool/fill :capacity 1 :wait-timeout (Duration/ofSeconds 2))]

    ;; Tie up the sole connection.
    (thread/execute executor
      (with-open [pg (pool/borrow pool)]
        (sql/eq pg ["SELECT pg_sleep($1)" 1])))

    ;; When the tied up connection finishes its work, it returns the connection
    ;; into the pool, making it available to the next caller.
    (is (= [{"n" 42}] @(thread/submit executor
                         (with-open [pg (pool/borrow pool)]
                           (sql/eq pg ["SELECT $1 AS n" 42])))))))

(deftest borrow-throw-on-timeout
  (with-open [executor (Executors/newFixedThreadPool 2)
              pool (pool/fill :capacity 1 :wait-timeout (Duration/ofSeconds 1))]

    ;; Tie up the sole connection.
    (thread/execute executor
      (with-open [pg (pool/borrow pool)]
        (sql/eq pg ["SELECT pg_sleep($1)" 2])))

    ;; The pool cannot supply a connection in time; throw.
    (is (thrown-match? ExceptionInfo {::anomalies/category ::anomalies/unavailable}
          (unwrap-ex @(thread/submit executor
                        (with-open [pg (pool/borrow pool)]
                          (sql/eq pg ["SELECT $1 AS n" 42]))))))))

(deftest borrow-pool-closed
  (let [pool (pool/fill :capacity 1)]
    (.close pool)

    ;; Attempting to borrow a connection from a closed pool throws.
    (is (thrown-match? ExceptionInfo {::anomalies/category ::anomalies/incorrect}
          (with-open [pg (pool/borrow pool)]
            (sql/eq pg ["SELECT $1 AS n" 42]))))))

(deftest borrow-reopen
  (with-open [reactor (tcp-crusher/make-reactor)
              crusher (tcp-crusher/make-crusher reactor :bind-port 10080 :connect-port 5433)
              pool (pool/fill
                     :port 10080
                     :capacity 1
                     :connect-timeout (Duration/ofSeconds 5)
                     ;; Validate connection on each borrow.
                     :validate-after-idle (Duration/ofNanos 0))]

    ;; Sanity check that the pool can yield connections.
    (is (= [{"n" 1}] (with-open [pg (pool/borrow pool)]
                       (sql/eq pg ["SELECT $1 AS n" 1]))))

    ;; Emulate a network blip.
    (TcpCrusher/.reopen crusher)

    ;; The pool validates the connection before handing it to the caller. The
    ;; pool notices that the connection is dead, and replaces it with a new
    ;; one.
    (is (= [{"m" 2}] (with-open [pg (pool/borrow pool)]
                       (sql/eq pg ["SELECT $1 AS m" 2]))))))

(deftest borrow-close-no-validate-throws
  (with-open [reactor (tcp-crusher/make-reactor)
              crusher (tcp-crusher/make-crusher reactor :bind-port 10080 :connect-port 5433)
              pool (pool/fill
                     :port 10080
                     :capacity 1
                     ;; Never validate a connection.
                     :validate-after-idle (Duration/ofSeconds Integer/MAX_VALUE))]

    (is (= [{"n" 1}] (with-open [pg (pool/borrow pool)]
                       (sql/eq pg ["SELECT $1 AS n" 1]))))

    ;; The connection between PostgreSQL and the client dies.
    (TcpCrusher/.close crusher)

    (is (thrown-match? ExceptionInfo {::anomalies/category ::anomalies/fault}
          (with-open [pg (pool/borrow pool)]
            (sql/eq pg ["SELECT $1 AS m" 2]))))))

(deftest borrow-close-validate-throws
  (with-open [reactor (tcp-crusher/make-reactor)
              crusher (tcp-crusher/make-crusher reactor :bind-port 10080 :connect-port 5433)
              pool (pool/fill
                     :port 10080
                     :capacity 1
                     ;; Validate connection on each borrow.
                     :validate-after-idle (Duration/ofSeconds 0)
                     :retry/max-retries 0)]

    (is (= [{"n" 1}] (with-open [pg (pool/borrow pool)]
                       (sql/eq pg ["SELECT $1 AS n" 1]))))

    ;; The connection between PostgreSQL and the client dies.
    (TcpCrusher/.close crusher)

    (is (thrown-match? ExceptionInfo {:host "localhost"
                                      :port 10080
                                      ::anomalies/category ::anomalies/unavailable}
          (with-open [pg (pool/borrow pool)]
            (sql/eq pg ["SELECT $1 AS m" 2]))))))

(deftest borrow-retry
  (with-open [executor (Executors/newFixedThreadPool 2)
              reactor (tcp-crusher/make-reactor)
              crusher (tcp-crusher/make-crusher reactor :bind-port 10080 :connect-port 5433)
              pool (pool/fill
                     :port 10080
                     :capacity 1
                     :connect-timeout (Duration/ofSeconds 5)
                     :validate-after-idle (Duration/ofNanos 0))]

    (is (= [{"n" 1}]
          (with-open [pg (pool/borrow pool)]
            (sql/eq pg ["SELECT $1 AS n" 1]))))

    ;; Close TCP connection.
    (TcpCrusher/.close crusher)

    (let [latch (CountDownLatch. 1)
          p (promise)]
      ;; While the connection is closed, attempt a query.
      (thread/execute executor
        (CountDownLatch/.countDown latch)
        (let [result (with-open [pg (pool/borrow pool)]
                       (sql/eq pg ["SELECT $1 AS m" 2]))]
          (deliver p result)))

      ;; Wait for the latch to open before reopening the connection.
      (CountDownLatch/.await latch)

      ;; Wait for a spell to ensure that Muutos has sent off the query.
      (Thread/sleep 150)

      ;; Reopen connection.
      (TcpCrusher/.open crusher)

      ;; The attempted query eventually succeeds.
      (is (= [{"m" 2}] @(thread/submit executor (deref p 5000 ::timeout)))))))

(deftest return-busy
  (with-open [pool (pool/fill :capacity 1)]
    (with-open [pg (pool/borrow pool)]
      (sql/eq pg ["BEGIN"]))

    (with-open [pg (pool/borrow pool)]
      (is (= :idle (connection/tx-status pg))))

    (with-open [pg (pool/borrow pool)]
      (sql/eq pg ["BEGIN"] ["CREATE TEMPORARY TABLE t (n int)"]))

    (with-open [pg (pool/borrow pool)]
      (is (= :idle (connection/tx-status pg)))

      (is (thrown-match? {:cause :undefined-table
                          :error-code "42P01"
                          :severity "ERROR"}
            (sql/eq pg ["SELECT * FROM t"]))))

    (with-open [pg (pool/borrow pool)]
      (sql/sq pg "BEGIN; CREATE TEMPORARY TABLE t (n int); INSERT INTO t (n) VALUES (1)"))

    (with-open [pg (pool/borrow pool)]
      (is (= :idle (connection/tx-status pg)))

      (is (thrown-match? {:cause :undefined-table
                          :error-code "42P01"
                          :severity "ERROR"}
            (sql/eq pg ["SELECT * FROM t"]))))

    ;; The connection is idle and works.
    (with-open [pg (pool/borrow pool)]
      (is (= :idle (connection/tx-status pg)))
      (is (= [{"n" 1}] (sql/eq pg ["SELECT $1 AS n" 1]))))))

(defn ^:private q->seq [q ^long n]
  (let [ls (ArrayList. n)]
    (BlockingQueue/.drainTo q ls n)
    (seq ls)))

(deftest concurrency
  (let [n 1024
        q (ArrayBlockingQueue. n)]

    (with-open [pool (pool/fill
                       :capacity 10
                       :key-fn (fn [_table-oid attr-name] (keyword attr-name)))]

      (concurrently {:threads n}
        (let [expected-uuid (random-uuid)]
          (with-open [pg (pool/borrow pool)]
            (let [actual-uuid (-> (sql/eq pg ["SELECT $1 AS id" expected-uuid]) peek :id)]
              (BlockingQueue/.put q (= expected-uuid actual-uuid)))))))

    (is (every? true? (q->seq q n)))))
