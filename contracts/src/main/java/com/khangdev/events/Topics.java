package com.khangdev.events;

public final class Topics {
  public static final String PROGRESS = "learning.progress.v1";
  public static final String COMPLETED = "learning.completed.v1";
  public static final String VIEW_DLT = PROGRESS + ".view.dlt";
  public static final String ROUTER_DLT = PROGRESS + ".router.dlt";
  public static final String BADGE_DLT = COMPLETED + "-dlt";
  public static final String VIEW_RECOVERY = "lab.redrive.view.v1";
  public static final String ROUTER_RECOVERY = "lab.redrive.router.v1";
  public static final String BADGE_RECOVERY = "lab.redrive.badge.v1";

  private Topics() {}
}
