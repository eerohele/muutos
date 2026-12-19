(ns muutos.pool
  "A database connection pool."
  (:require [cognitect.anomalies :as-alias anomalies]
            [muutos.impl.anomaly :refer [anomaly!]]
            [muutos.impl.connection :as connection :refer [Connection]]
            [muutos.impl.lockable :as lockable :refer [Lockable with-lock]]
            [muutos.impl.resilience :refer [with-retry]])
  (:import (clojure.lang Ratio)
           (java.lang AutoCloseable)
           (java.time Duration)
           (java.util ArrayList)
           (java.util.concurrent.atomic AtomicBoolean)
           (java.util.concurrent BlockingDeque LinkedBlockingDeque TimeUnit)
           (java.util.concurrent.locks ReentrantLock)))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(defprotocol ^:private Pool
  (^AutoCloseable borrow [this] "Borrow a connection from the pool.")
  (stats [this] "Return a map of stats for this connection pool."))

(defn ^:private acquire-candidate [q wait-timeout]
  (or (BlockingDeque/.pollFirst q (Duration/.toNanos wait-timeout) TimeUnit/NANOSECONDS)
    (anomaly! "Timed out leasing connection from pool" ::anomalies/unavailable)))

(defn ^:private supplant
  [connection {:retry/keys [^long max-retries ^long base-delay-ms ^long cap-ms]
               :or {max-retries 10
                    base-delay-ms 100
                    cap-ms 10000}
               :as options}]
  (try
    (with-retry {:max-retries max-retries
                 :base-delay-ms base-delay-ms
                 :cap-ms cap-ms}
      (connection/open options))
    (finally
      (AutoCloseable/.close connection))))

(defn ^:private suitable? [connection validate-after-idle]
  (or (<= ^long (connection/idle connection) (Duration/.toNanos validate-after-idle))
    (connection/alive? connection)))

(defn ^:private expect-msg! [connection expected-msg]
  (let [actual-msg (connection/read connection {})]
    (when-not (= expected-msg actual-msg)
      (anomaly! "Unexpected message" ::anomalies/fault actual-msg)
      (AutoCloseable/.close connection))))

(defn ^:private close! [q n]
  (let [connections (ArrayList. ^int n)]
    (BlockingDeque/.drainTo q connections n)
    (run! AutoCloseable/.close connections)))

(defn ^:private pick-connection
  [q lock {:keys [wait-timeout validate-after-idle]
           :as options}]

  (ReentrantLock/.lock lock)

  (try
    (let [candidate (acquire-candidate q wait-timeout)]
      (or
        (and (suitable? candidate validate-after-idle) candidate)
        (supplant candidate options)))
    (finally
      (ReentrantLock/.unlock lock))))

(defn ^:private fill-pool
  "Given a java.util.concurrent.BlockingQueue and options, fill the queue with
  connections.

  If opening any of the connections throws, close all connections opened thus
  far, then rethrow."
  [q {:keys [^long capacity] :as options}]
  (loop [n 0]
    (let [success? (try
                     (when (< n capacity)
                       (let [connection (connection/open options)]
                         (BlockingDeque/.add q connection)
                         true))
                     (catch Exception ex
                       ;; If opening a connection throws, close all of the
                       ;; connections we opened so far, and rethrow.
                       (try (close! q n) (catch Exception _))
                       (throw ex)))]

      (when success? (recur (inc n))))))

(def ^:private default-options
  {:capacity 10
   :wait-timeout (Duration/ofSeconds 10)
   :validate-after-idle (Duration/ofMillis 500)})

(defn fill
  "Given options, return a connection pool.

  Options:

  - `:capacity` (`long`, default: `10`)

    The capacity of the pool.

  - `:wait-timeout` (`java.time.Duration, default: `PT10S`)

    The duration to wait for an available connection when borrowing.

    Muutos may overshoot the timeout if the connection Muutos gets from the
    pool is dead and must be replaced.

  - `:validate-after-idle` (`java.time.Duration, default: `PT0.5S`)

    When a connection has been idle for this duration, validate it upon borrow.

  For other options, see `muutos.sql-client/connect`."
  ^AutoCloseable [& {:as options}]
  (let [{:keys [capacity] :as options} (merge connection/default-options default-options options)
        connection-lock (ReentrantLock.)
        close-lock (ReentrantLock.)
        q (LinkedBlockingDeque. ^int capacity)
        closed? (AtomicBoolean. false)]

    (fill-pool q options)

    ^{:type ::pool}
    (reify
      Pool
      (borrow [_]
        ;; I think there's a race possible here. If thread A closes the pool,
        ;; but thread B manages to squeeze past the closed? gate before that.
        ;;
        ;; However, the worst thing that can happen, I think, is that thread B
        ;; will time out waiting for a connection from the pool instead of
        ;; getting the "Pool closed" exception immediately, so maybe not a huge
        ;; deal?
        (if (AtomicBoolean/.get closed?)
          (anomaly! "Pool closed" ::anomalies/incorrect)
          (let [connection (pick-connection q connection-lock options)]
            (reify
              Connection
              (id [_] (connection/id connection))
              (certificate-hash [_] (connection/certificate-hash connection))
              (secure? [_] (connection/secure? connection))
              (secure [_ _] (anomaly! "Cannot secure open connection" ::anomalies/incorrect))
              (closed? [_] (connection/closed? connection))
              (enqueue [_ msg] (connection/enqueue connection msg))
              (options [_] (connection/options connection))
              (oid [_ parameter] (connection/oid connection parameter))
              (read [_ state] (connection/read connection state))
              (write [_ message] (connection/write connection message))
              (flush [_] (connection/flush connection))
              (idle [_] (connection/idle connection))
              (set-last-used! [_ nanos] (connection/set-last-used! connection nanos))
              (alive? [_] (connection/alive? connection))
              (tx-status [_] (connection/tx-status connection))
              (aux [_ f] (connection/aux connection f))
              (log [_ level event-name data] (connection/log connection level event-name data))

              AutoCloseable
              (close [_]
                (with-lock connection
                  ;; We keep track of the transaction status by reading the
                  ;; status from the last ReadyForQuery response, so this is a
                  ;; quick check (not a network round-trip).
                  (let [tx-status (connection/tx-status connection)]
                    ;; If the caller hands the pool a busy (in-transaction)
                    ;; connection, roll back the transaction so that the next
                    ;; caller doesn't get a busy connection.
                    (when-not (= :idle tx-status)
                      (connection/enqueue connection {:type :simple-query :query "ROLLBACK"})
                      (connection/flush connection)
                      (expect-msg! connection {:type :command-complete :command "ROLLBACK"})
                      (expect-msg! connection {:type :ready-for-query :tx-status :idle})))

                  ;; Put the connection we just used into the front of the
                  ;; dequeue so that the next caller is likelier to get a hot
                  ;; connection.
                  (if (BlockingDeque/.offerFirst q connection)
                    (connection/set-last-used! connection (System/nanoTime))
                    ;; Is it possible that the pool is full when we try to
                    ;; return the connection to it? No? Yes? Maybe? Is closing
                    ;; the connection the right thing to do then?
                    (AutoCloseable/.close connection))))

              Lockable
              (lock [_]
                (lockable/lock connection))))))

      (stats [_]
        (let [state (if (AtomicBoolean/.get closed?) :defunct :extant)]
          {:state state
           :busy (case state
                   :defunct (Ratio. (BigInteger/valueOf 0) capacity)
                   (let [size (BigInteger/valueOf (BlockingDeque/.size q))
                         cap (BigInteger/valueOf capacity)]
                     (Ratio. (BigInteger/.subtract cap size) cap)))}))

      AutoCloseable
      (close [_]
        (ReentrantLock/.lock close-lock)

        (try
          (when-not (AtomicBoolean/.get closed?)
            (close! q capacity)
            (AtomicBoolean/.set closed? true))
          (finally
            (ReentrantLock/.unlock close-lock)))))))

(comment
  (def pool (fill :port 5437)) #_(.close pool)
  (stats pool)

  (require '[muutos.sql-client :as sql])
  (with-open [pg (borrow pool)] (sql/sq pg "SELECT 1 AS n"))
  ,,,)

(defmethod print-method ::pool [o ^java.io.Writer w]
  (.write w (format "<<< muutos.pool.Pool %s >>>" (stats o))))
