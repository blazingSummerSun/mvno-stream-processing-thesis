package com.example.mvno

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

@SpringBootApplication
class MvnoApplication

fun main(args: Array<String>) {
    runApplication<MvnoApplication>(*args)
}
