(ns ^:no-doc muutos.impl.error
  (:require [cognitect.anomalies :as-alias anomalies]
            [muutos.error :as-alias error]
            [muutos.impl.anomaly :refer [anomaly!]])
  (:import (java.lang AutoCloseable)))

(set! *warn-on-reflection* true)

(defn handle! [connection ex]
  (if (= ::error/server-error (-> ex ex-data :kind))
    (throw ex)
    (do
      (AutoCloseable/.close connection)
      (anomaly! (ex-message ex) ::anomalies/fault (ex-data ex) ex))))
