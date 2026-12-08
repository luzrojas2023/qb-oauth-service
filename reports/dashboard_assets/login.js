"use strict";

document.getElementById("login-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const button = document.getElementById("sign-in");
  const status = document.getElementById("login-status");
  const password = document.getElementById("password");
  if (button.disabled) return;
  button.disabled = true;
  button.textContent = "Signing in…";
  status.textContent = "";
  try {
    const response = await fetch("/auth/login", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ email: document.getElementById("email").value, password: password.value }),
    });
    const data = await response.json();
    if (!response.ok) throw new Error(data.message || "Could not sign in. Please try again.");
    password.value = "";
    window.location.assign("/reports/dashboard");
  } catch (error) {
    status.className = "status error";
    status.textContent = error.message || "Could not reach the sign-in service. Please try again.";
    button.disabled = false;
    button.textContent = "Sign in";
  }
});
