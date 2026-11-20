(ns muutos.sql-client.thread-safe-test
  (:require [clojure.test :refer [deftest is]]
            [muutos.sql-client :refer [connect eq lq oid sq] :as sql]
            [muutos.test.concurrency :refer [concurrently]])
  (:import (java.lang AutoCloseable)
           (java.util ArrayList)
           (java.util.concurrent ArrayBlockingQueue BlockingQueue)))

(set! *warn-on-reflection* true)

(defn ^:private key-fn [_ attr-name] (keyword attr-name))

(defn $ ^AutoCloseable [& {:as opts}]
  (connect
    (merge {:database "test" :key-fn key-fn :port 5432} opts)))

(defn ^:private q->set [q ^long n]
  (let [ls (ArrayList. n)]
    (BlockingQueue/.drainTo q ls n)
    (set ls)))

(def ^:private N 1000)

(deftest test-eq
  (with-open [pg ($)]
    (let [ids (vec (repeatedly N (fn [] (random-uuid))))
          uidq (ArrayBlockingQueue. N)
          retq (ArrayBlockingQueue. N)]

      (ArrayBlockingQueue/.addAll uidq ids)

      (concurrently {:threads N}
        (let [uuid (ArrayBlockingQueue/.take uidq)]
          (.put retq (-> (eq pg ["SELECT $1 AS id" uuid]) peek :id))))

      (is (= (set ids) (q->set retq N))))))

(deftest test-sq
  (with-open [pg ($)]
    (let [ids (vec (repeatedly N (fn [] (str (random-uuid)))))
          uidq (ArrayBlockingQueue. N)
          retq (ArrayBlockingQueue. N)]

      (ArrayBlockingQueue/.addAll uidq ids)

      (concurrently {:threads N}
        (let [uuid (ArrayBlockingQueue/.take uidq)]
          (.put retq (-> (sq pg (format "SELECT '%s' AS id" uuid)) peek :id))))

      (is (= (set ids) (q->set retq N))))))

(deftest test-lq
  (with-open [pg ($)]
    (let [ids (vec (repeatedly N (fn [] (random-uuid))))
          uidq (ArrayBlockingQueue. N)
          retq (ArrayBlockingQueue. N)
          q (lq "SELECT $1 AS id" {:oids [(oid :uuid)]})]

      (ArrayBlockingQueue/.addAll uidq ids)

      (concurrently {:threads N}
        (let [uuid (ArrayBlockingQueue/.take uidq)]
          (.put retq (-> (q pg uuid) first :id))))

      (is (= (set ids) (q->set retq N))))))
