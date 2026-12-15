(ns muutos.sql-client.thread-safe-test
  (:require [clojure.test :refer [deftest is use-fixtures]]
            [muutos.sql-client :refer [connect eq lq oid sq] :as sql]
            [muutos.test.concurrency :refer [concurrently]])
  (:import (java.lang AutoCloseable)
           (java.util ArrayList)
           (java.util.concurrent ArrayBlockingQueue BlockingQueue)))

(set! *warn-on-reflection* true)

(use-fixtures :each
  (fn [f]
    (with-open [client (connect :port 5432)]
      (eq client ["DROP DATABASE IF EXISTS test WITH (FORCE)"])
      (eq client ["CREATE DATABASE test"]))

    (f)))

(defn ^:private key-fn [_ attr-name] (keyword attr-name))

(defn $ ^AutoCloseable [& {:as opts}]
  (connect
    (merge {:database "test" :key-fn key-fn :port 5432} opts)))

(defn ^:private q->seq [q ^long n]
  (let [ls (ArrayList. n)]
    (BlockingQueue/.drainTo q ls n)
    (seq ls)))

(def ^:private N 1024)

(deftest test-eq
  (with-open [pg ($)]
    (let [q (ArrayBlockingQueue. N)]

      (concurrently {:threads N}
        (let [expected-uuid (random-uuid)
              actual-uuid (-> (eq pg ["SELECT $1 AS id" expected-uuid]) peek :id)]
          (BlockingQueue/.put q (= expected-uuid actual-uuid))))

      (is (every? true? (q->seq q N))))))

(deftest test-sq
  (with-open [pg ($)]
    (let [q (ArrayBlockingQueue. N)]

      (concurrently {:threads N}
        (let [expected-uuid (str (random-uuid))
              actual-uuid (-> (sq pg (format "SELECT '%s' AS id" expected-uuid)) peek :id)]
          (BlockingQueue/.put q (= expected-uuid actual-uuid))))

      (is (every? true? (q->seq q N))))))

(deftest test-lq
  (with-open [pg ($)]
    (let [q (ArrayBlockingQueue. N)
          s (lq "SELECT $1 AS id" {:oids [(oid :uuid)]})]

      (concurrently {:threads N}
        (let [expected-uuid (random-uuid)
              actual-uuid (-> (s pg expected-uuid) first :id)]
          (BlockingQueue/.put q (= expected-uuid actual-uuid))))

      (is (every? true? (q->seq q N))))))
