from django.urls import path

from . import views

app_name = "pagamento"

urlpatterns = [
    path("", views.index, name="index"),
]
