Для того, чтобы локально работали тесты, использующие код из hadoop-артефактов, было добавлено:
1. Зависимость в build.gradle testRuntimeOnly 'com.sparkutils:hadoop-bare-naked-local-fs:0.2.0'
 [com.sparkutils:hadoop-bare-naked-local-fs:0.2.0](https://github.com/sparkutils/hadoop-bare-naked-local-fs)
2. Файл \src\test\resources\core-site.xml в котором необходмо указать 2 параметра:
    fs.file.impl=com.globalmentor.apache.hadoop.fs.BareLocalFileSystem
    fs.AbstractFileSystem.file.impl=org.apache.hadoop.fs.local.BareStreamingLocalFileSystem
3. Переменная окружения для запуска тестов в build.gradle: it.environment("HADOOP_HOME", project.rootProject.layout.getProjectDirectory().asFile.toPath().resolve('dev/hadoop').toAbsolutePath().toString())
4. Для корректной работы указанной выше зависимости необходимо само наличие файла winutils.exe с любым содержимым в папке <HADOOP_HOME>/bin.

Для того чтобы системные настройки HDFS, Hive и Kerberos конфигурировались автоматически спрингом необходимы следующие файлы:
HDFS:
    core-site.xml
    hdfs-site.xml
Hive:
    hive-site.xml
Kerberos:
    krb5cc_cache
Чтобы они подхватывались автомматически необходимо указать следующие переменные env:
export HADOOP_CONG_DIR=/conf_root/hadoop/conf
export JAVA_TOOL_OPTIONS="-Djava.security.krb5.conf=/conf_root/krb5.conf"
export KRB5CCNAME=/path/to/krb5cc_$(id -u)