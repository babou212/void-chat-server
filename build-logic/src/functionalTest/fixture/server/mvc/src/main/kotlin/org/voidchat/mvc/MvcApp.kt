package org.voidchat.mvc

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

// The fixture has no database, so the DataSource the JDBC starter would configure is left out.
@SpringBootApplication(excludeName = ["org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration"])
class MvcApp

fun main(args: Array<String>) {
    runApplication<MvcApp>(*args)
}
