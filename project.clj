(defproject thepredictus "0.1.0-SNAPSHOT"
  :description "FIXME: write description"
  :url "http://example.com/FIXME"
  :license {:name "Eclipse Public License"
            :url "http://www.eclipse.org/legal/epl-v10.html"}
  :dependencies [[org.clojure/clojure "1.8.0"]
                 [com.github.yannrichet/JMathPlot "1.0.1"]
                 [net.mikera/core.matrix "0.51.0"]
                 ;;[net.mikera/core.matrix.testing "0.0.4"]
                 ;;[aparapi-matrix "0.1.0-SNAPSHOT"]
                 ;;[incanter "1.9.0"]

                 [http-kit "2.1.18"]
                 [org.clojure/data.json "0.2.6"]
                 
                 [ronaldsuwandi/neuralnetworks "0.2.1"]
                 [cc.artifice/clj-ml "0.6.0"]

                 [liberator "0.14.1"]
                 [compojure "1.5.1"]
                 [ring "1.5.0"]
                 
                 ;;[midje "1.8.3"]
                 [potemkin "0.4.3"]
                 ;;[calx "0.2.1"]
                 ;;[uncomplicate/commons "0.1.0"]
                 [uncomplicate/clojurecl "0.5.0"]
                 ;;[uncomplicate/clojurecl "0.1.1"]
                 [uncomplicate/neanderthal "0.5.0"]
                 ;;[uncomplicate/neanderthal "0.3.0"]

                 [org.jocl/jocl "0.2.0-RC00"]
                 ;;[org.jocl/jocl "0.1.9"]
                 
                 [com.googlecode.matrix-toolkits-java/mtj "1.0.4"]
                 [com.googlecode.netlib-java/netlib-java "1.1"]
                 [clojure-csv "2.0.1"]
                 [org.clojure/tools.trace "0.7.9"]
                 ]
  :main ^:skip-aot thepredictus.core
  :target-path "target/%s"
  :profiles {:uberjar {:aot :all}}
  ;;:resource-paths ["src/aparapi/aparapi.jar"]
  ;;:resource-paths ["src/jocl/jocl-0.2.0-RC01-SNAPSHOT.jar"]
  ;;:jvm-opts [;;"-Dcom.amd.aparapi.executionMode=GPU"
             ;;"-Djava.library.path=src/aparapi"
             ;;"-Dcom.amd.aparapi.enableShowExecutionModes=true"]
  ;;:jvm-opts ["-Djava.library.path=src/jocl"]
  :java-source-paths ["src/juzzy"
                      ;;"src/elm-java"
                      ])
