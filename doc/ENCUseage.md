## 密码加密使用方法
### 1. 加密密码
项目使用 Jasypt 进行加密，格式为 ENC(加密后的字符串) 。

加密步骤 ：

```
// 使用 PasswordEncryptor 加密
PasswordEncryptor encryptor = new PasswordEncryptor("你的加密密钥");

// 加密明文密码
String plainPassword = "your_mysql_password";
String encrypted = encryptor.encrypt(plainPassword);
// 结果: ENC(abc123xyz...)
```
### 2. 命令行加密工具
创建一个简单的加密工具类：

EncryptionTool.java
flink-mysql-sync-starter\src\main\java\com\example\flink\util\EncryptionTool.java

+ 45 - 0

查看变更

### 3. 使用示例
方式一：命令行加密（推荐）

```
# 设置加密密钥（环境变量）
set ENCRYPT_PASSWORD=mySecretKey

# 加密密码
java -cp flink-mysql-sync-starter-1.0.0.jar com.example.flink.util.
EncryptionTool encrypt "your_mysql_password"

# 输出: ENC(abc123xyz...)
```
方式二：Java 代码加密

```
PasswordEncryptor encryptor = new PasswordEncryptor("mySecretKey");
String encrypted = encryptor.encrypt("your_mysql_password");
// 结果: ENC(abc123xyz...)
```
### 4. 配置使用
将加密后的密码填入 application.properties ：

```
source.password=ENC(abc123xyz...)
sink.password=ENC(def456uvw...)
```
### 5. 运行时解密
在 MySqlSyncJob.java 中自动解密：

```
// 解密密码
private static void decryptPasswords(SyncJobConfig jobConfig, ParameterTool 
params) {
    String encryptPassword = params.get("encrypt.password", 
        System.getenv("ENCRYPT_PASSWORD"));
    
    if (encryptPassword != null) {
        PasswordEncryptor encryptor = new PasswordEncryptor(encryptPassword);
        
        // 解密 Source 密码
        String sourcePwd = jobConfig.getSourceConfig().getPassword();
        if (encryptor.isEncrypted(sourcePwd)) {
            jobConfig.getSourceConfig().setPassword(encryptor.decrypt
            (sourcePwd));
        }
        
        // 解密 Sink 密码
        String sinkPwd = jobConfig.getSinkConfig().getPassword();
        if (encryptor.isEncrypted(sinkPwd)) {
            jobConfig.getSinkConfig().setPassword(encryptor.decrypt(sinkPwd));
        }
    }
}
```
### 6. 提交作业时指定密钥
```
flink run \
  -c com.example.flink.MySqlSyncJob \
  flink-mysql-sync-starter-1.0.0.jar \
  -config application.properties \
  -encrypt.password mySecretKey
```
### 安全建议
1. 不要 将加密密钥硬编码在代码中
2. 不要 将加密密钥提交到版本控制
3. 使用环境变量或安全密钥管理服务传递密钥
4. 定期更换加密密钥并重新加密密码



## 密码加密功能实现完成
### 新增文件
1. EncryptionTool.java - 命令行加密工具
   
   - 支持 encrypt 、 decrypt 、 interactive 三种模式
   - 密钥优先级：命令行参数 > 环境变量 > 默认密钥
   - 交互模式提供友好的用户界面
2. EncryptionExample.java - Java 代码使用范例
   
   - 5 个完整使用范例
   - 提供 quickEncrypt() 和 quickDecrypt() 快捷方法
### 更新文件
1. MySqlSyncJob.java - 完善解密逻辑
   
   - 支持命令行参数 -encrypt.password
   - 支持环境变量 ENCRYPT_PASSWORD
   - 自动检测加密格式并解密
2. application.properties - 添加加密说明
### 使用方式
1. 命令行加密

```
# 使用默认密钥
java -cp 
"flink-mysql-sync-starter-1.0.0.
jar;lib/*" com.example.flink.util.
EncryptionTool encrypt 
"your_password"

# 指定密钥
java -cp 
"flink-mysql-sync-starter-1.0.0.
jar;lib/*" com.example.flink.util.
EncryptionTool encrypt 
"your_password" "mySecretKey"
```
2. Java 代码加密

```
String encrypted = EncryptionTool.
encrypt("your_password", 
"your_key");
// 结果: ENC(abc123...)
```
3. 提交作业时解密

```
# 方式1: 命令行参数
flink run -c com.example.flink.
MySqlSyncJob 
flink-mysql-sync-starter-1.0.0.jar 
\
  -config application.properties \
  -encrypt.password mySecretKey

# 方式2: 环境变量
set ENCRYPT_PASSWORD=mySecretKey
flink run -c com.example.flink.
MySqlSyncJob 
flink-mysql-sync-starter-1.0.0.jar 
\
  -config application.properties
```
### 配置文件格式
```
source.password=ENC
(fLEWHzJGW1tVABfS9+w3+amRJrKjXg/
T0Ls5WmwTZHM=)
sink.password=ENC
(o2ZrKqlvWtWFWPV8vYfedk8yjn
+DfCAY5AX+dOYnqDk=)
```
