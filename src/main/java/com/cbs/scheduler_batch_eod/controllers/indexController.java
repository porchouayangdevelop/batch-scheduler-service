package com.cbs.scheduler_batch_eod.controllers;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
//@RequestMapping("")
@CrossOrigin(origins = "*")
public class indexController {

  @GetMapping("/")
  public ResponseEntity<String> index() {
    return ResponseEntity.status(HttpStatus.OK).body("Welcome to Scheduler REST API + Apache kafka streaming data using java Spring Boot Framework");
  }

}
