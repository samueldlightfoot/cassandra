#define _GNU_SOURCE
#include <pthread.h>
#include <sched.h>
#include <stdio.h>
#include <stdlib.h>
#include <stdatomic.h>
#include <time.h>
#include <unistd.h>
#define ITERS 20000
static _Alignas(64) _Atomic int flag;
static void pin(int c){cpu_set_t s;CPU_ZERO(&s);CPU_SET(c,&s);pthread_setaffinity_np(pthread_self(),sizeof s,&s);}
static void *pong(void *a){pin(*(int*)a);for(int i=0;i<ITERS;i++){while(atomic_load_explicit(&flag,memory_order_acquire)!=1);atomic_store_explicit(&flag,0,memory_order_release);}return 0;}
static double now(){struct timespec t;clock_gettime(CLOCK_MONOTONIC,&t);return t.tv_sec*1e9+t.tv_nsec;}
int main(){int n=sysconf(_SC_NPROCESSORS_ONLN);
 for(int i=0;i<n;i++){for(int j=0;j<n;j++){if(i==j){printf("%5d",0);continue;}
  double best=1e18;for(int r=0;r<3;r++){atomic_store(&flag,0);pthread_t t;int jj=j;pthread_create(&t,0,pong,&jj);pin(i);
   double t0=now();for(int k=0;k<ITERS;k++){atomic_store_explicit(&flag,1,memory_order_release);while(atomic_load_explicit(&flag,memory_order_acquire)!=0);}
   double d=(now()-t0)/ITERS;pthread_join(t,0);if(d<best)best=d;}
  printf("%5.0f",best);fflush(stdout);}printf("\n");}}
